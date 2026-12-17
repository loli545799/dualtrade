"""Run one isolated loopback pair. No inherited account or proxy variables."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

ENV = {"PATH": "/usr/bin:/bin", "TSAN_OPTIONS": "halt_on_error=1",
       "UBSAN_OPTIONS": "halt_on_error=1", "ASAN_OPTIONS": "detect_leaks=1",
       "TMPDIR": tempfile.gettempdir()}
DEBUG = ["gdb", "--nx", "--nh", "--batch", "--return-child-result",
         "-ex", "set disable-randomization off", "-ex", "set startup-with-shell off",
         "-ex", "set auto-load off", "-ex", "set print thread-events off", "-ex", "run",
         "-ex", "python if gdb.selected_thread(): gdb.execute('bt 12')", "--args"]


def certificate(path):
    cert, key = path/"cert.pem", path/"key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt",
                    "ec_paramgen_curve:prime256v1", "-nodes", "-days", "1",
                    "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", key, "-out", cert], env=ENV, check=True, stderr=subprocess.PIPE)
    return cert, key


def launch(folder, name, command, timeout, tsan=False, server=False):
    path = folder/(name+".log")
    deadline = time.monotonic()+timeout
    for _ in range(128 if tsan else 1):
        with path.open("w") as log:
            p = subprocess.Popen((DEBUG if tsan else [])+list(map(str, command)),
                                 cwd=folder, env=ENV, stdout=log, stderr=subprocess.STDOUT)
        try:
            if server:
                while p.poll() is None:
                    port = re.search(r"READY port=(\d+)", path.read_text())
                    if port:
                        return p, port[1]
                    if time.monotonic()>=deadline:
                        raise TimeoutError(name)
                    time.sleep(.02)
            else:
                with (folder/(name+".rss")).open("w") as out:
                    while p.poll() is None:
                        if time.monotonic()>=deadline:
                            raise TimeoutError(name)
                        try:
                            status = Path(f"/proc/{p.pid}/status").read_text()
                            match = re.search(r"VmRSS:\s+(\d+)", status)
                            if match:
                                print(time.monotonic_ns(), match[1], file=out, flush=True)
                        except (FileNotFoundError, ProcessLookupError):
                            pass
                        try:
                            p.wait(timeout=.5)
                        except subprocess.TimeoutExpired:
                            pass
        except BaseException:
            p.kill()
            p.wait()
            raise
        output = path.read_text(errors="replace")
        if "WARNING: ThreadSanitizer" in output or "runtime error:" in output or "ERROR: " in output:
            raise RuntimeError(output)
        if tsan and ("FATAL: ThreadSanitizer: unexpected memory mapping" in output or
                     all(x in output for x in ("SIGSEGV", "__sanitizer::internal_mmap",
                                                "__tsan::InitializeAllocator", "_dl_init"))):
            continue
        if server:
            raise RuntimeError(output)
        return p.returncode, output
    raise RuntimeError("TSan startup retries exhausted")


def cpu_counts():
    with open("/proc/stat") as f:
        counts={parts[0]:list(map(int, parts[1:])) for line in f
                if (parts:=line.split()) and parts[0] in {"cpu0", "cpu1", "cpu2", "cpu3"}}
    if len(counts)!=4:
        raise RuntimeError("missing CPU counters")
    return counts


def run(folder, build, tape, *, tsan=False, negative=False, provenance=None, **config):
    folder.mkdir()
    if provenance:
        config.update(provenance)
    config["cpu_start"]=cpu_counts()
    started = time.time()
    client = build/"dualtrade_stress"
    mode = config.get("mode", "read")
    seconds = config.setdefault("seconds", 2)
    private = int(mode!="read")
    def options(keys):
        return [v for k in keys if k in config for v in ("--"+k.replace("_", "-"), str(config[k]))]
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        cert, key = certificate(Path(tmp))
        cmd = [build/"mock_exchange", "--tape", tape, "--cert", cert, "--key", key, "--private", private]
        cmd += options("seconds depth speed factor pool offset_us jitter_us drop_every cut disconnect partial reject duplicate delay_us overload".split())
        server, port = launch(folder, "server", cmd, 180, tsan, True)
        base = [client, "--port", port, "--cert", cert]
        try:
            if negative:
                with tempfile.TemporaryDirectory(dir=folder) as other:
                    wrong, _ = certificate(Path(other))
                    result, output = launch(folder, "untrusted", base[:-1]+[wrong, "--probe", 1], 120, tsan)
                    if result!=1 or "certificate verify failed" not in output:
                        raise RuntimeError(output)
            cmd = base+options("mode rate depth pool active interval_us capital burst period_ms merge priority capacity refresh_probe".split())
            cmd += ["--factor", config.get("client_factor", config.get("factor", 1))]
            code, output = launch(folder, "client", cmd, seconds+180, tsan)
            result, message = launch(folder, "stop", base+["--stop", 1], 120, tsan)
            if result or server.wait(timeout=30):
                raise RuntimeError(message+(folder/"server.log").read_text())
        finally:
            if server.poll() is None:
                server.kill()
                server.wait()
    config.update(exit=code, started=started, ended=time.time(), tape=tape.name, cpu_end=cpu_counts())
    for edge in ("start", "end"):
        snapshot=folder/("window-"+edge)
        if snapshot.exists():
            config["window_"+edge]={k:list(map(int, v)) for k,*v in
                    (line.split() for line in snapshot.read_text().splitlines())}
    (folder/"config.json").write_text(json.dumps(config, indent=2))
    message = (folder/"server.log").read_text()
    aborted=any(key in config for key in ("cut", "disconnect", "overload"))
    if config.get("rate_check"):
        aborted="50011=0 " not in message or "50061=0 " not in message
        if aborted and not re.search(r"code=500(11|61)\b", output):
            raise RuntimeError("missing throttle response")
    if ("PASS invariants" not in message or "active=0" not in message
            or (aborted and (code!=1 or "FAIL " not in output))
            or (not aborted and (code or "UNRESOLVED" in output or "RISK " not in output))):
        raise RuntimeError(output[-1200:]+message)
    return output, message
