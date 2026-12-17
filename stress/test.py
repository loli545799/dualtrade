"""CTest smoke, isolation checks and synthetic clock alignment."""
import json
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
        pool=256, factor=100, seconds=2, offset_us=50, jitter_us=25, drop_every=13)
    result=summarize(path)
    print(result)
    assert result["n"]==160 and result["lost"]==result["unresolved"]==0
    assert 2<=result["seconds"]<4 and result["invariant"]["errors"]=="0"
    assert int(result["invariant"]["batches"])>0 and min(result["arrive"])>0
    assert len(result["minutes"])==2
    assert result["risk"][0]["admitted"]==result["risk"][0]["closed"]


def guards(folder, build, tsan):
    prod=build.parent/"dualtrade"
    root=HERE.parent
    options=("port host key cert probe stop interval-us capital factor pool active merge priority "
             "mode rate burst period-ms capacity depth offset-us jitter-us drop-every private tape "
             "speed disconnect cut partial reject duplicate overload delay-us").split()
    for opt in options:
        code, out=launch(folder, "production",
            [prod, "run", "okx-swap", "BTC", "--strategy", "sample", "--shadow", "--"+opt, 1], 90, tsan)
        if code!=1 or "unknown run option" not in out:
            raise AssertionError((opt, code, out))
    for address in ("localhost", "127.1", "127.0.0.2", "0.0.0.0", "192.0.2.1", "::1"):
        code, out=launch(folder, "address", [build/"dualtrade_stress","--host",address], 90, tsan)
        assert code==1 and "literal 127.0.0.1 required" in out, (address, code, out)
    assert subprocess.run(["grep", "-REn", r"#\s*include.*stress/|DT_STRESS", root/"include", root/"src"]).returncode==1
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


if __name__=="__main__":
    if sys.argv[1]=="stats":
        stats()
    else:
        with tempfile.TemporaryDirectory() as tmp:
            {"guards": guards, "smoke": smoke}[sys.argv[1]](
                Path(tmp), Path(sys.argv[2]).resolve(), "tsan" in sys.argv)
