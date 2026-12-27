"""Five interleaved Release comparisons. No timing threshold runs in CTest."""
import argparse
import subprocess
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import median


def jobs(build, tape, baseline=None):
    # With a reference build compare the same strategy on both revisions.
    # The default still compares sample_order to the strategy in one binary.
    reference = [baseline/"tick_bench", "--strategy"] if baseline else [build/"tick_bench"]
    yield "tick", "old", "3", reference
    yield "tick", "new", "3", [build/"tick_bench", "--strategy"]
    if tape is None:
        return
    bench = build/"strategy_bench"
    for five in ("0", "1"):
        yield "depth", five, "3", [bench, "depth", tape, five, "30"]
    for levels in ("400", "5"):
        for mode in ("0", "1", "2"):
            yield "book"+levels, mode, "3", [bench, "book", tape, levels, "50", mode]
    for mode in ("single", "batch"):
        yield "writes", mode, "0,3", ["bash", "tests/queue.sh", build/"queue_bench", "300", mode]
    for mode in ("shared", "split"):
        yield "quota", mode, "0,1,2", [build/"quota_bench", "3", mode]


def collect(rows, case, mode, output):
    digest = None
    for line in output.splitlines():
        parts = line.split()
        if not parts:
            continue
        kind = parts[0]
        fields = dict(x.split("=", 1) for x in parts if "=" in x)
        if kind in ("DEPTH", "FEATURE", "OFFLINE"):
            if fields["allocations"] != "0":
                raise ValueError("allocation in " + case)
            digest = fields["hash"]
        elif kind == "OPS":
            rows[case, mode, fields["threads"], "pairs_per_s"].append(float(fields["pairs_per_s"]))
        elif kind == "COLD":
            rows[case, mode, fields["ms"], "cpu_pct"].append(float(fields["cpu_pct"]))
        elif kind in ("DIST", "TICK"):
            segment = fields["segment"]
            if kind == "TICK" and segment != "t0-t2":
                continue
            if case == "writes" and parts[1].split("-")[0] != parts[1].split("-")[1]:
                continue
            for quantile in ("p50", "p99", "p999"):
                field = quantile + ("_ns" if kind == "TICK" else "")
                rows[case, mode, parts[1], segment+"."+quantile].append(int(fields[field]))
    return digest


def summarize(rows):
    for key, values in rows.items():
        if len(values) != 5:
            raise ValueError(f"incomplete {key} {values}")
        print("RESULT", *key, f"median={median(values)} min={min(values)} max={max(values)}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--build", type=Path, default=Path("build"))
    parser.add_argument("--baseline-build", type=Path,
                        help="compare tick_bench --strategy across two builds")
    parser.add_argument("--tape", type=Path, help="also run P1, P2, P3 and P5")
    parser.add_argument("--cold-log", type=Path, help="summarize the separate P4 idle scan")
    args = parser.parse_args()
    if args.baseline_build:
        if args.tape or args.cold_log:
            parser.error("--baseline-build compares only the strategy tick path")
        for directory in (args.baseline_build, args.build):
            if not (directory/"tick_bench").is_file():
                parser.error(f"missing tick_bench in {directory}")
        if (args.baseline_build/"tick_bench").samefile(args.build/"tick_bench"):
            parser.error("--baseline-build must reference a distinct tick_bench binary")
    rows = defaultdict(list)
    if args.cold_log:
        for line in args.cold_log.read_text().splitlines():
            if line.startswith("SCAN "):
                mode = dict(x.split("=") for x in line.split()[1:])["mode"]
            elif line.startswith(("COLD ", "DIST ")):
                collect(rows, "idle", mode, line)
        summarize(rows)
        return
    digests = {}
    for iteration in range(1, 6):
        for case, mode, cpus, cmd in jobs(args.build, args.tape, args.baseline_build):
            print("RUN", datetime.now(timezone.utc).isoformat(), iteration, case, mode, flush=True)
            output = subprocess.check_output(["taskset", "-c", cpus, *cmd], text=True,
                                             env={"PATH": "/usr/bin:/bin"})
            print(output, end="")
            digest = collect(rows, case, mode, output)
            if case not in ("quota", "writes"):
                if not digest or digest != digests.setdefault(case, digest):
                    raise ValueError("output mismatch in " + case)
    summarize(rows)
    passed = True
    for q in ("p50", "p99"):
        old, new = (median(rows["tick", mode, "BTC-USDT", "t0-t2."+q]) for mode in ("old", "new"))
        print("TICK_GATE", q, f"old_ns={old} new_ns={new} change_pct={100*(new/old-1):+.3f}")
        passed &= new <= 1.05*old
    if not passed:
        raise SystemExit("tick latency regression above 5%")


if __name__ == "__main__":
    main()
