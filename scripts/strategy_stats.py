"""Summarize complete three-window public strategy runs. All times are ns."""
from pathlib import Path
from statistics import median
import argparse


def parse(file, symbol):
    stats = {}
    with file.open() as stream:
        for line in stream:
            parts = line.split()
            if len(parts) < 3 or parts[0] not in ("DIST", "BLOCK", "WORKER", "DECISIONS"):
                continue
            kind = parts[0]
            if kind != "WORKER" and parts[1] != symbol:
                continue
            row = dict(item.split("=", 1) for item in parts[1:] if "=" in item)
            if kind == "DIST":
                stats[row["segment"]] = {k: int(v) for k, v in row.items() if k != "segment"}
            elif kind == "WORKER":
                if float(row["seconds"]) != 600:
                    raise ValueError(f"incomplete window in {file}")
                stats["worker" + row["worker"]] = float(row["cpu_pct"])
            elif kind == "BLOCK":
                stats["block"] = (int(row["possible"]), int(row["quotes"]))
            else:
                stats["orders"] = int(row["orders"])
    if stats["block"][1] != stats["t0-t2"]["n"] or stats["block"][0] != stats["block-bound"]["n"]:
        raise ValueError(f"inconsistent counts in {file}")
    return stats


def summarize(directory, config, symbol):
    data = [parse(directory / f"{config}{i}.log", symbol) for i in range(1, 4)]
    count, quotes = map(sum, zip(*(d["block"] for d in data)))
    print(config, symbol, f"possible={count}/{quotes} pct={100*count/quotes:.6f}",
          *(f"cpu{i}={median(d[f'worker{i}'] for d in data):.4f}" for i in range(2)))
    for key in data[0]:
        if not isinstance(data[0][key], dict):
            continue
        rows = [d[key] for d in data if d.get(key, {}).get("n")]
        if not rows:
            continue
        print(key, "windows", len(rows), "n", sum(r["n"] for r in rows),
              *(f"{q}={median(r[q] for r in rows)}" for q in ("p50", "p99", "p999")),
              "max", max(r["max"] for r in rows))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("configs", nargs="*", default=["base", "five", "warm", "full", "delta"])
    parser.add_argument("--symbol", default="ALL")
    args = parser.parse_args()
    if (args.directory / "pgo1.log").is_file() and args.configs == parser.get_default("configs"):
        args.configs = [*args.configs, "pgo"]
    for label in args.configs:
        summarize(args.directory, label, args.symbol)
