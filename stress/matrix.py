"""Run stages sequentially, pinning the control plane to CPU 0."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import subprocess
import os
from pathlib import Path
import time

from harness import run

REPO=Path(__file__).resolve().parents[1]


def digest(path):
    with path.open("rb") as f:
        h=hashlib.sha256()
        for chunk in iter(lambda: f.read(1024*1024), b""):
            h.update(chunk)
    return h.hexdigest()


def identify(build):
    def git(*cmd):
        return subprocess.check_output(["git", *cmd], cwd=REPO, text=True).strip()
    return dict(commit=git("rev-parse", "HEAD"), clean=not git("status","--porcelain"),
                sha256={name:digest(build/name) for name in ("mock_exchange", "dualtrade_stress")})


def campaign(root, build, tape, label):
    expected=identify(build)
    if not expected["clean"]:
        raise RuntimeError("commit all changes before measuring")
    manifest=root/(label+".manifest.json")
    with manifest.open("x") as f:
        json.dump(dict(**expected, tape_sha256=digest(tape)), f, indent=2)
    return expected


def groups(stage, mid, speed):
    if stage in ("R1","mid","T1"):
        for m in ([mid] if stage=="mid" else [1,20,40,"max"] if stage=="T1" else [1,5,20,"max"]):
            for depth in ("five", "delta"):
                yield f"R1-{depth}-{m}", dict(depth=depth, speed=m,
                      seconds=30 if m=="max" else min(30, 600//m))
    if stage=="R2":
        for m in [1, 10]:
            yield f"R2-{m}", dict(depth="delta", speed=m, seconds=60//m)
    writes = dict(depth="five", speed=10, mode="chase", factor=100, seconds=20, rate=500)
    if stage=="T2":
        # Observe arrivals against the unmodified server window. A throttle
        # must still stop the client. Continue with a fresh pair next round.
        yield "T2-real", dict(writes, factor=1, rate=0, overload=1, rate_check=True)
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
    parser.add_argument("stage", choices=["R1", "mid", "R2", "R3", "overload", "R4", "R5", "T1", "T2", "final"])
    parser.add_argument("--rounds", type=int, default=3, choices=[1, 2, 3])
    parser.add_argument("--mid", type=int, choices=[3, 10, 40])
    parser.add_argument("--speed", type=float)
    parser.add_argument("--tape", type=Path)
    args=parser.parse_args()
    if args.stage=="mid" and not args.mid or args.stage=="R5" and not args.speed:
        parser.error("specify --mid or --speed for this stage")
    os.sched_setaffinity(0, {0})
    root=args.root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    tape=args.tape.resolve() if args.tape else root/("market.peak" if args.stage=="R2" else "market.full")
    build=args.build.resolve()
    # No concurrent reductions or per-window statistical work.
    expected=campaign(root, build, tape, args.stage)
    stages=("T1","T2") if args.stage=="final" else (args.stage,)
    for stage in stages:
        rounds=args.rounds if stage in ("R1","mid","R2","R3","T1","T2") else 1
        for r in range(1, rounds+1):
            batch=list(groups(stage, args.mid, args.speed))
            if r%2==0:
                batch.reverse()
            for name, config in batch:
                folder=root/f"{name}.{r}"
                current=identify(build)
                if current!=expected:
                    raise RuntimeError("revision, working tree or binaries changed")
                print(datetime.now(timezone.utc), folder.name, config, flush=True)
                t=time.monotonic()
                _, msg=run(folder, build, tape, provenance=current, **config)
                print(msg.strip(), flush=True)
                (folder/"complete").write_text(json.dumps({"elapsed":time.monotonic()-t}))
    if identify(build)!=expected:
        raise RuntimeError("campaign inputs changed")
    print(datetime.now(timezone.utc), "done")


if __name__=="__main__":
    main()
