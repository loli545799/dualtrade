"""One interleaved OKX demo comparison. Only ws-cycle may write, without retries."""
import argparse
import base64
import datetime as dt
from decimal import Decimal
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
ENV = {"PATH": "/usr/bin:/bin", "LC_ALL": "C"}
MARKETS = {"okx-spot": "BTC-USDT", "okx-swap": "BTC-USDT-SWAP"}
MODES = {"base": [], "pin": [], "busy": ["--busy-poll"], "warm": ["--warm-us", "1000"]}
EVENTS = "cycles,instructions,cache-misses,L1-icache-load-misses,context-switches,cpu-migrations,task-clock,duration_time"
SEGMENTS = ["t0-t1", "t1-t2", "t0-t2", "t2-t2b", "t2b-t2c", "t2c-t3", "t2-t3", "t0-t3"]


def check(ok, error):
    if not ok:
        raise SystemExit(error)


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Audit:
    """Read-only, independent demo checks. Never log responses or identifiers."""
    def __init__(self):
        with os.fdopen(os.open(".env.okx-demo", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)) as f:
            s = os.fstat(f.fileno())
            check(stat.S_ISREG(s.st_mode) and s.st_uid == os.getuid() and stat.S_IMODE(s.st_mode) == 0o600,
                  "Expected private OKX demo configuration")
            lines = f.read().splitlines()
        keys = dict(line.split("=", 1) for line in lines)
        check(len(lines) == 3 and set(keys) == {"DT_OKX_DEMO_KEY", "DT_OKX_DEMO_SECRET",
                                              "DT_OKX_DEMO_PASSPHRASE"} and all(keys.values()),
              "Invalid OKX demo configuration")
        self.keys = keys
        self.conn = http.client.HTTPSConnection("www.okx.com", timeout=8)

    def get(self, path):
        stamp = utc()
        sig = hmac.digest(self.keys["DT_OKX_DEMO_SECRET"].encode(), (stamp+"GET"+path).encode(), "sha256")
        self.conn.request("GET", path, headers={
            "OK-ACCESS-KEY": self.keys["DT_OKX_DEMO_KEY"], "OK-ACCESS-TIMESTAMP": stamp,
            "OK-ACCESS-SIGN": base64.b64encode(sig).decode(),
            "OK-ACCESS-PASSPHRASE": self.keys["DT_OKX_DEMO_PASSPHRASE"], "x-simulated-trading": "1"})
        reply = self.conn.getresponse()
        data = json.loads(reply.read())
        check(reply.status == 200 and data.get("code") == "0" and isinstance(data["data"], list),
              "REST audit failed, no retries")
        return data["data"]

    def flat(self, symbol):
        check(not self.get("/api/v5/trade/orders-pending?instId="+symbol), "Pending orders, stop")
        if symbol.endswith("-SWAP"):
            positions = self.get("/api/v5/account/positions?instId="+symbol)
            check(all(Decimal(row["pos"]) == 0 for row in positions), "Nonzero swap position, stop")

    def order(self, symbol, cid):
        row, = self.get("/api/v5/trade/order?instId="+symbol+"&clOrdId="+cid)
        check(row["instId"] == symbol and row["clOrdId"] == cid and row["ordType"] == "post_only"
              and row["side"] == "buy" and row["state"] == "canceled" and Decimal(row["accFillSz"]) == 0,
              "Unconfirmed demo cancellation or unexpected fill")
        time.sleep(.08)


def observe(pid, seen):
    # Sample only scheduling metadata. The perf child execs the demo launcher.
    try:
        children = Path(f"/proc/{pid}/task/{pid}/children").read_text().split()
        for child in children:
            base = Path("/proc") / child
            if (base / "comm").read_text().strip() != "dualtrade":
                continue
            for task in (base / "task").iterdir():
                cpu = int((task / "stat").read_text().rsplit(")", 1)[1].split()[36])
                seen.setdefault(int(task.name), set()).add(cpu)
    except (OSError, IndexError, ValueError):
        pass  # A short-lived resolver may exit while sampling.


def measure(cmd, pinned):
    seen = {}
    with tempfile.TemporaryDirectory() as tmp:
        stats = Path(tmp) / "perf"
        prefix = ["taskset", "-c", "2"] if pinned else []
        perf = prefix + ["perf", "stat", "-x", ";", "-o", str(stats), "-e", EVENTS, "--"]
        with subprocess.Popen(perf+cmd, env=ENV, text=True, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE) as proc:
            while True:
                try:
                    out, err = proc.communicate(timeout=.2)
                    break
                except subprocess.TimeoutExpired:
                    observe(proc.pid, seen)
        if proc.returncode:
            codes = re.findall(r"(?:HTTP |s?Code=|code=)\d+", err)
            raise SystemExit(f"Session failed ({proc.returncode}, {codes}), inspect demo journal. No retries.")
        counters = stats.read_text().strip()
    return out.splitlines(), counters, list(seen.values())


def audit_state(audit):
    for market, symbol in MARKETS.items():
        p = subprocess.run(["./scripts/demo.sh", "recover", market, "BTC"], env=ENV,
                           text=True, capture_output=True)
        check(not p.returncode and p.stdout.strip() == f"RECOVER {market} {symbol} journal_ids=0 active=0",
              "Inspect journal or active orders before continuing")
        audit.flat(symbol)
    balance, = audit.get("/api/v5/account/balance?ccy=USDT")
    check(any(x["ccy"] == "USDT" and Decimal(x.get("availBal") or 0) >= 15
              for x in balance["details"]), "Insufficient demo balance")


def run(audit, emit, cycle, mode, market):
    symbol = MARKETS[market]
    n = 20 if cycle else 1
    audit.flat(symbol)
    audit.conn.close()
    cmd = ["./scripts/demo.sh", "ws-cycle", market, "BTC", str(n), *MODES[mode], "--submit-demo"]
    emit(f"RUN round={cycle} mode={mode} market={market} n={n} cpu={'auto' if mode=='base' else 2} {utc()}")
    lines, counters, threads = measure(cmd, mode != "base")
    emit("END "+utc())
    ids, segments, samples = set(), [], []
    loops = 0
    for line in lines:
        fields = dict(p.split("=", 1) for p in line.split() if "=" in p)
        if line.startswith("WS_CYCLE "):
            cid = fields["id"]
            check(re.fullmatch(r"dt[0-9a-f]{24}", cid) and cid not in ids
                  and line.startswith(f"WS_CYCLE {market} {symbol} ")
                  and fields["status"] == "canceled" and fields["filled"] == "0" and "ack_us" in fields,
                  "Unexpected WS result")
            ids.add(cid)
            samples.append(line.replace(cid, "[redacted]"))
            audit.order(symbol, cid)
        elif line.startswith("TICK "):
            check(line.split()[1] == symbol and int(fields["n"]) == int(fields["total"]) == n
                  and 0 <= int(fields["p50_ns"]) <= int(fields["max_ns"]), "Invalid timing sample")
            segments.append(fields["segment"])
            emit(line)
        elif line.startswith("LOOP "):
            check(int(fields["busy_poll"]) == (mode == "busy")
                  and int(fields["warm_us"]) == (1000 if mode == "warm" else 0)
                  and (mode != "warm" or not cycle or int(fields["warm_runs"]) > 0), "Wrong WS loop")
            loops += 1
            emit(line)
    check(len(ids) == n and segments == SEGMENTS and loops == int(mode in ("busy","warm")),
          "Incomplete session data")
    audit.flat(symbol)
    emit("REST_AUDIT checked="+str(n)+" post_only_buy=all canceled=all filled=0 pending=0"
         + (" nonzero_positions=0" if market=="okx-swap" else ""))
    emit("PERF\n"+counters)
    masks = ["+".join(map(str, sorted(cpus))) for cpus in threads]
    emit("THREADS sampled_cpu_per_tid="+(",".join(masks) or "unobserved"))
    if mode != "base":
        check(all(cpus == {2} for cpus in threads), "Unexpected execution CPU")
    for sample in samples:
        emit(sample)
    print(utc(), "verified", cycle, market, mode, n, flush=True)


def main():
    parser = argparse.ArgumentParser(description="Places and cancels 482 OKX demo orders, BTC only.")
    parser.add_argument("--submit-demo", action="store_true", required=True)
    parser.add_argument("--output", type=Path, required=True, help="New output file")
    args = parser.parse_args()
    os.umask(0o077)
    with args.output.open("x") as f:
        def emit(line):
            print(line, file=f, flush=True)
        os.chdir(ROOT)
        check(2 in os.sched_getaffinity(0) and len(os.sched_getaffinity(0)) > 1, "Need CPU 2 and an unpinned baseline")
        audit = Audit()
        audit_state(audit)
        emit("OKX Demo Trading. CPU 2 for pin/busy/warm. Single BBO. Round 0 excluded.")
        for cmd in (["uname","-srmo"], ["perf","--version"], ["git","rev-parse","HEAD"],
                    ["sha256sum","build/dualtrade"]):
            emit(subprocess.check_output(cmd, env=ENV, text=True).strip())
        emit(next(x for x in Path("/proc/cpuinfo").read_text().splitlines() if "model name" in x))
        emit("Release. perf stat -x ';' -e "+EVENTS+" -- ./scripts/demo.sh ws-cycle ... --submit-demo")
        for mode, market in zip(("busy","warm"), MARKETS):
            run(audit, emit, 0, mode, market)
        for i in range(1,4):
            direction = -1 if i == 2 else 1
            for mode in list(MODES)[::direction]:
                for market in list(MARKETS)[::direction]:
                    run(audit, emit, i, mode, market)
        audit_state(audit)
        audit.conn.close()
        emit("FINAL checked=482 post_only_buy=482 canceled=482 filled=0 pending=0 nonzero_swap_positions=0 unresolved_ids=0")


if __name__ == "__main__":
    main()
