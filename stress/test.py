"""CTest smoke, isolation checks and synthetic clock alignment."""
import json
import os
import re
import shlex
import shutil
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

from harness import launch, run
from prepare import event, SECOND
from stats import aligned, growing, knee, quantiles, queue_stats, summarize, utilization

HERE = Path(__file__).resolve().parent


def fixture(path):
    data=json.loads((HERE/"fixture.json").read_text())
    with path.open("wb") as out:
        out.write(struct.pack("<q", 20*SECOND))
        for t in range(20):
            for s, base in enumerate(data["bases"]):
                symbol=base+"-USDT-SWAP"
                for channel, obj in zip([0, 2, 3], data["frames"]):
                    obj["arg"]["instId"]=symbol
                    row=obj["data"][0]
                    row["ts"]=str(1797516484201+1000*t)
                    if channel==3:
                        row.update(instId=symbol, tradeId=str(t+1))
                    else:
                        row.update(seqId=t+1)
                    event(out, t*SECOND, s, channel, json.dumps(obj, separators=(",", ":")).encode())


def smoke(folder, build, tsan):
    tape=folder/"tiny.full"
    fixture(tape)
    path=folder/"smoke"
    run(path, build, tape, tsan=tsan, negative=True, mode="chase", speed=10, rate=100,
        pool=256, factor=100, seconds=2, offset_us=50, jitter_us=25, drop_every=13, refresh_probe=1)
    result=summarize(path)
    print(result)
    assert result["n"]==160 and result["lost"]==result["unresolved"]==0
    assert 2<=result["seconds"]<4 and result["invariant"]["errors"]=="0"
    assert int(result["invariant"]["batches"])>0 and min(result["arrive"])>0
    assert len(result["minutes"])==2
    for w in result["workers"]:
        assert int(w["launches"])==4 and int(w["launch_min"])>0
        assert w["service_new"]==w["launch_new"]
    assert result["risk"][0]["admitted"]==result["risk"][0]["closed"]


def rate(folder, build, tsan):
    tape=folder/"tiny.full"
    fixture(tape)
    path=folder/"limited"
    output,_=run(path,build,tape,tsan=tsan,mode="chase",speed=10,rate=500,
                 pool=256,factor=1,seconds=2)
    result=summarize(path)
    denials=sum(int(w["token_denials"]) for w in result["workers"])
    print("token_denials",denials,result["invariant"],result["risk"])
    assert "tokens=60 " in output and denials>0
    assert result["n"]==160 and min(result["arrive"])>0
    assert all(result["invariant"][key]=="0" for key in ("errors","50011","50061","active"))
    assert all(w["active"]=="0" for w in result["workers"])


def graph(build):
    modules={"trading", "dt_core", "dt_market", "dt_oms", "dt_risk", "dt_strategy", "dt_simulation",
             "dt_runtime", "dt_adapter_binance", "dt_adapter_okx"}
    regular=modules|{"network", "dualtrade", "mock_exchange", "capture_public"}
    isolated={"loopback", "dualtrade_stress"}
    production_sources=set()
    loopback_sources=set()
    seen=set()
    for row in json.loads((build.parent/"compile_commands.json").read_text()):
        args=shlex.split(row["command"])
        match=re.search(r"CMakeFiles/([^/]+)\.dir/", args[args.index("-o")+1])
        if not match or match[1] not in regular|isolated:
            continue
        target=match[1]
        seen.add(target)
        paths=[]
        it=iter(args)
        for arg in it:
            for flag in ("-I","-isystem","-iquote"):
                if arg.startswith(flag):
                    paths.append((Path(row["directory"])/(arg[len(flag):] or next(it))).resolve())
                    break
        if target in regular:
            assert not any(p==HERE or HERE in p.parents for p in paths), row
            assert "-DDT_BUILD_LOOPBACK" not in args, row
            if target in modules:
                production_sources.add(Path(row["file"]).resolve())
        else:
            assert paths.index(HERE)<paths.index(HERE.parent/"include"), row
            assert "-DDT_BUILD_LOOPBACK" in args, row
            if target=="loopback":
                loopback_sources.add(Path(row["file"]).resolve())
    assert seen==regular|isolated, seen
    assert production_sources <= loopback_sources, production_sources-loopback_sources
    names=subprocess.check_output(["nm","-C", build.parent/"dualtrade"],text=True)
    assert names and not re.search(r"dt::net::(configure|listen_port|leaf)\b", names)


def reject(folder, prod, opt, tsan):
    trace=folder/"production.strace"
    tracer=shutil.which("strace")
    if not tracer:
        raise RuntimeError("strace required for production option checks")
    cmd=["env","-i","ASAN_OPTIONS=detect_leaks=0",tracer,"-qq","-f","-e","trace=%file,connect,socket,mmap",
         "-e","inject=socket:error=EPERM","-o",trace,prod,"run","okx-swap","BTC",
         "--strategy","sample","--shadow","--"+opt,"1"]
    with tempfile.TemporaryDirectory(dir=folder) as empty:
        for _ in range(64 if tsan else 1):
            p=subprocess.run(cmd,cwd=empty,env={"PATH":os.defpath},stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT,text=True,timeout=15)
            calls=trace.read_text()
            assert not any(Path(empty).iterdir()) and not re.search(r"\.env|socket\(|connect\(",calls), opt
            if tsan and "FATAL: ThreadSanitizer: unexpected memory mapping" in p.stdout:
                continue
            # strace already owns ptrace. Identify the GCC TSan loader collision
            # by its fixed allocator reservation immediately before SIGSEGV.
            if (tsan and p.returncode==-11 and not p.stdout and
                    re.search(r"mmap\(0x720000000000, 1099511635968, PROT_NONE, .*MAP_FIXED.*"
                              r" = 0x720000000000\n\d+ +--- SIGSEGV .*si_code=SI_KERNEL, si_addr=NULL",calls)):
                continue
            if p.returncode!=1 or p.stdout.strip()!="error: unknown run option":
                raise AssertionError((opt,p.returncode,p.stdout,calls[-600:]))
            return
    raise RuntimeError("TSan did not start")


def guards(folder, build, tsan):
    prod=build.parent/"dualtrade"
    options=("port host key cert probe stop interval-us capital factor pool active merge priority "
             "mode rate burst period-ms capacity depth offset-us jitter-us drop-every private tape "
             "speed disconnect cut partial reject duplicate overload delay-us refresh-probe").split()
    for opt in options:
        reject(folder,prod,opt,tsan)
    for address in ("localhost", "127.1", "127.0.0.2", "0.0.0.0", "192.0.2.1", "::1"):
        code, out=launch(folder, "address", [build/"dualtrade_stress","--host",address], 90, tsan)
        assert code==1 and "literal 127.0.0.1 required" in out, (address, code, out)

    assert b"literal 127.0.0.1 required" not in prod.read_bytes()
    client=(build/"dualtrade_stress").read_bytes()
    assert b"literal 127.0.0.1 required" in client and b".env.okx" not in client
    assert b"SSL_CTX_set_default_verify_paths" not in client


def stats():
    before={f"cpu{i}":[0]*10 for i in range(4)}
    after={k:[20,0,5,70,5,0,0,0,12,0] for k in before}
    assert utilization(before,after)==[25]*4
    sends=[(100,110,1,0,0,0,12), (105,115,1,0,0,1,12), (180,182,1,1,0,0,12)]
    quotes=[(181,190,1,1,0,0,12), (118,123,1,0,0,1,12)]
    events=list(aligned(sends, quotes))
    assert events==[(105,118,123,115), (180,181,190,182)]
    q=queue_stats(events, 100, 100)
    assert q["total"]==[10,18,18] and q["wait"]==[1,13,13] and q["local"]==[5,9,9]
    assert quantiles(range(1,1001))==[500,990,999]
    backlog=queue_stats([(20,2000020,2000021,21), (30,32,34,31),
                         (2100000,2100030,2100040,2100002)], 10, 3000000)
    assert backlog["clear_ns"]==2100010 and not backlog["open"]
    try:
        list(aligned(sends[:1], quotes))
        raise AssertionError("missing sends accepted")
    except ValueError:
        pass
    def point(p99, parts=(1,1,1,1)):
        return {"total":[1,p99,5], "quarters":parts}
    data={"1":[point(20)],"5":[point(40)],"20":[point(42),point(41),point(40)]}
    assert knee(data)=="20"
    data["5"]=[point(30,(1,2,3,4))]
    assert growing(data["5"][0]["quarters"]) and knee(data)=="5"
    assert knee({"1":[point(5)],"max":[point(10)]}) is None
    spikes={"1":[point(5)]*3,"max":[point(1),point(1000),point(2)]}
    assert knee(spikes) is None
    spikes["max"]=[point(11),point(11),point(1)]
    assert knee(spikes)=="max"


if __name__=="__main__":
    if sys.argv[1]=="graph":
        graph(Path(sys.argv[2]).resolve())
    elif sys.argv[1]=="stats":
        stats()
    else:
        with tempfile.TemporaryDirectory() as tmp:
            {"guards": guards, "smoke": smoke, "rate": rate}[sys.argv[1]](
                Path(tmp), Path(sys.argv[2]).resolve(), "tsan" in sys.argv)
