"""Generate comparable tables from the JSON files produced by stats.py."""
from collections import defaultdict
import json
from pathlib import Path
from statistics import median
import sys


def fmt(n):
    return f"{n:.3f}".rstrip("0").rstrip(".")


def center(values):
    return fmt(median(values))


def span(values):
    return "–".join(dict.fromkeys(map(fmt, [min(values),max(values)])))


def row(*cols):
    print("|", " | ".join(str(x) for x in cols), "|")


def report(groups):
    for name, runs in sorted(groups.items()):
        print(name, "rounds", len(runs), "wall", round(sum(r["elapsed"] for r in runs), 3))
        for r in runs:
            if "window" in r:
                print("CPU 0/1/2/3 %", r["window"], "whole run", r["machine"])
            if r["config"].get("rate_check"):
                print("T2", r["seconds"], "50011",r["invariant"]["50011"], "50061",r["invariant"]["50061"],
                      "arrivals", r["arrive"], "waits", r["waits"], "token ns", r["token"])
        if any(r["config"]["exit"] for r in runs):
            for r in runs:
                print(r["errors"], r["invariant"], "unresolved", r["unresolved"])
            continue

        def scalar(key):
            return center([r[key] for r in runs])

        def vector(key, divisor=1000):
            return "/".join(center([x/divisor for x in a]) for a in zip(*(r[key] for r in runs)))

        def p99(key):
            return span([r[key][1]/1000 for r in runs])

        if not name.startswith("R3"):
            row(name, scalar("rate"), vector("per_lane",1), vector("wait"), vector("local"),
                vector("total"), p99("total"), scalar("pct"), vector("bound"), vector("depth"),
                vector("cpu",1), scalar("server_cpu"), sum(r["lost"] for r in runs))
            print("block range", span([r["pct"] for r in runs]), "episodes",
                  [(r["episodes"], round(r["clear_ns"]/1e6, 3), r["open"]) for r in runs])
        if "write" in runs[0]:
            row(name, vector("arrive",1), vector("write"), p99("write"), scalar("mean_batch"),
                vector("batch_q",1), scalar("waits"), vector("token"), vector("cancel"), p99("cancel"))
        if name.startswith("R4"):
            print("recovery ms", [round(int(w["recovery_ns"])/1e6, 3)
                                   for r in runs for w in r["workers"]])
        if name=="R5":
            run,=runs
            minutes=defaultdict(list)
            for m in run["minutes"]:
                minutes[int(m["minute"])].append(m)
            for i, rss in enumerate(run["rss_kib"],1):
                data=sorted(minutes[i], key=lambda x:x["worker"])
                row(i, *["/".join(fmt(int(m[k])/1000) for k in ("p50","p99","p999"))
                         for m in data], fmt(rss/1024))
            print(run["invariant"], run["risk"])
        print("allocations", sum(r["allocations"] for r in runs), "unresolved",
              sum(r["unresolved"] for r in runs), "incomplete", sum(r.get("incomplete",0) for r in runs))


if __name__=="__main__":
    all_groups=defaultdict(list)
    for path in sorted(Path(sys.argv[1]).glob("*/summary.json")):
        all_groups[path.parent.name.rsplit(".",1)[0]].append(json.loads(path.read_text()))
    report(all_groups)
