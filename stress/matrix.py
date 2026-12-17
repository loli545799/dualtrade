"""Run stages sequentially, pinning the control plane to CPU 0."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time

from harness import run
from stats import fields, journal


def groups(stage, mid, speed):
    if stage=="R1" or stage=="mid":
        for m in ([mid] if stage=="mid" else [1, 5, 20, "max"]):
            for depth in ("five", "delta"):
                yield f"R1-{depth}-{m}", dict(depth=depth, speed=m,
                      seconds=30 if m=="max" else min(30, 600//m))
    if stage=="R2":
        for m in [1, 10]:
            yield f"R2-{m}", dict(depth="delta", speed=m, seconds=60//m)
    writes = dict(depth="five", speed=10, mode="chase", factor=100, seconds=20, rate=500)
    if stage=="R3":
        yield "R3-real", dict(writes, factor=1, rate=0)
        for merge, rates in [(1, [100, 500, 0]), (0, [500, 0])]:
            for rate in rates:
                yield f"R3-merge{merge}-{rate}", dict(writes, merge=merge, rate=rate,
                                                      pool=4096 if rate else 65536)
        for priority in [1, 0]:
            yield f"R3-priority{priority}", dict(writes, mode="burst", period_ms=4, burst=8,
                                                 priority=priority, pool=49152)
    if stage=="overload":
        yield "overload", dict(writes, factor=1, client_factor=100, overload=1)
    if stage=="R4":
        for fault, value in [("cut", 9500), ("delay_us", 5000), ("partial", 4000), ("duplicate", 1)]:
            yield "R4-"+fault, dict(writes, **{fault: value})
    if stage=="R5":
        yield "R5", dict(writes, speed=speed, seconds=600, pool=49152,
                         capacity=int(80000*max(1, speed)+80000))


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("build", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("stage", choices=["R1", "mid", "R2", "R3", "overload", "R4", "R5"])
    parser.add_argument("--rounds", type=int, default=3, choices=[1, 2, 3])
    parser.add_argument("--mid", type=int, choices=[3, 10, 40])
    parser.add_argument("--speed", type=float)
    args=parser.parse_args()
    if args.stage=="mid" and not args.mid or args.stage=="R5" and not args.speed:
        parser.error("specify --mid or --speed for this stage")
    os.sched_setaffinity(0, {0})
    root=args.root.resolve()
    tape=root/("market.peak" if args.stage=="R2" else "market.full")
    rounds=args.rounds if args.stage in ("R1", "mid", "R2", "R3") else 1
    for r in range(1, rounds+1):
        batch=list(groups(args.stage, args.mid, args.speed))
        if r%2==0:
            batch.reverse()
        for name, config in batch:
            folder=root/f"{name}.{r}"
            if (folder/"complete").exists():
                continue
            print(datetime.now(timezone.utc), folder.name, config, flush=True)
            t=time.monotonic()
            out, msg=run(folder, args.build.resolve(), tape, **config)
            print(msg.strip(), flush=True)
            session,=folder.glob("session-*")
            if args.stage!="overload" and "cut" not in config:
                risk,=fields(out,"RISK ")
                if risk["admitted"]!=risk["closed"] or journal(session):
                    raise RuntimeError("unresolved risk or journal")
                workers=fields(out,"WORKER ")
                sent,=fields(msg,"SENDS ")
                if len(workers)!=2 or sum(int(w["frames"]) for w in workers)!=int(sent["count"]):
                    raise RuntimeError("incomplete delivery")
                if args.stage!="R4" and any(int(w["allocations"]) for w in workers):
                    raise RuntimeError("allocation detected")
            if "partial" in config and not any(int(w["recoveries"]) for w in workers):
                raise RuntimeError("no batch recovery observed")
            if "duplicate" in config and "faults=0 " in msg:
                raise RuntimeError("no duplicate push observed")
            if "cut" in config and ("CUT " not in msg or "UNRESOLVED" not in out or "51603" not in out
                                    or journal(session)!=out.count("UNRESOLVED")):
                raise RuntimeError("missing unresolved cut")
            if args.stage=="overload" and ("50011=0 " in msg or "50011" not in out):
                raise RuntimeError("expected throttling")
            (folder/"complete").write_text(json.dumps({"elapsed": time.monotonic()-t}))
    print(datetime.now(timezone.utc), "done")


if __name__=="__main__":
    main()
