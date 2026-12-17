"""Check a strategy session with independent, read-only OKX demo GETs."""
import argparse
from collections import defaultdict
from decimal import Decimal
import http.client
import json
import os
from pathlib import Path
import re
import time

from bench_ws_warm import Audit, check


class StrategyAudit(Audit):
    def __init__(self):
        names = ("DT_OKX_DEMO_KEY", "DT_OKX_DEMO_SECRET", "DT_OKX_DEMO_PASSPHRASE")
        if not any(os.getenv(key) for key in names):
            super().__init__()
            return
        check(all(os.getenv(key) for key in names), "Incomplete demo environment")
        self.keys = {key: os.environ[key] for key in names}
        self.conn = http.client.HTTPSConnection("www.okx.com", timeout=8)


def position(api, symbol):
    check(re.fullmatch(r"[A-Z0-9]{1,20}-USDT(-SWAP)?", symbol), "Invalid instrument")
    if symbol.endswith("-SWAP"):
        rows = api.get("/api/v5/account/positions?instId=" + symbol)
        check(all(r["instId"] == symbol and r["posSide"] == "net" for r in rows), "Expected net mode")
        return sum((Decimal(r["pos"]) for r in rows), Decimal(0))
    base = symbol.split("-")[0]
    account, = api.get("/api/v5/account/balance?ccy=" + base)
    return sum((Decimal(b["cashBal"]) for b in account["details"] if b["ccy"] == base), Decimal(0))


def parse(lines):
    for line in lines:
        fields = line.split()
        if fields and fields[0] in ("CHILD", "PARENT", "POSITION", "RECONCILE"):
            yield fields[0], fields[1], dict(item.split("=", 1) for item in fields[2:])


def audit(api, lines, before):
    parents, counts, filled = {}, defaultdict(int), defaultdict(Decimal)
    positions, checks, ids = {}, {}, set()
    change = defaultdict(Decimal)
    for kind, symbol, row in parse(lines):
        check(symbol in before, "Unexpected instrument")
        if kind == "PARENT":
            key = symbol, row["id"]
            check(key not in parents and row["status"] in ("filled", "expired", "canceled"),
                  "Duplicate, failed or unresolved parent")
            check(Decimal(row["working"]) == 0, "Unresolved child amount")
            parents[key] = row
        elif kind == "CHILD":
            cid = row["id"]
            check(re.fullmatch(r"dt[a-f0-9]{24}", cid) and cid not in ids, "Invalid or duplicate ID")
            ids.add(cid)
            actual, = api.get("/api/v5/trade/order?instId=" + symbol + "&clOrdId=" + cid)
            state = actual["state"]
            quantity = Decimal(actual["accFillSz"])
            check(actual["instId"] == symbol and actual["clOrdId"] == cid and actual["side"] == row["side"]
                  and actual["ordType"] in ("post_only", "ioc", "fok", "limit")
                  and state in ("filled", "canceled", "mmp_canceled")
                  and ("canceled" if state == "mmp_canceled" else state) == row["status"]
                  and quantity == Decimal(row["filled"]) and 0 <= quantity <= Decimal(actual["sz"]),
                  "Unconfirmed child or fill mismatch")
            if row["parent"] != "0":
                key = symbol, row["parent"]
                counts[key] += 1
                filled[key] += quantity
            change[symbol] += quantity if row["side"] == "buy" else -quantity
            if not symbol.endswith("-SWAP") and actual.get("feeCcy") == symbol.split("-")[0]:
                change[symbol] += Decimal(actual["fee"] or "0")
            time.sleep(.08)
        elif kind == "POSITION":
            check(symbol not in positions and row["active"] == "0", "Active or duplicate position")
            positions[symbol] = Decimal(row["net"])
        else:
            check(symbol not in checks and row["match"] == "1", "Reconciliation mismatch")
            checks[symbol] = row
    check(ids and parents and set(counts) == set(parents), "Missing children or parents")
    for key, parent in parents.items():
        check((parent["status"] == "filled") == (filled[key] == Decimal(parent["quantity"])),
              "Parent terminal status mismatch")
        check(filled[key] == Decimal(parent["filled"]) <= Decimal(parent["quantity"]) and
              counts[key] == int(parent["children"]), "Parent quantity or count mismatch")
    check(before.keys() == positions.keys() == checks.keys(), "Missing instrument")
    for symbol, initial in before.items():
        actual = position(api, symbol)
        check(actual == Decimal(initial) + change[symbol] == positions[symbol] ==
              Decimal(checks[symbol]["actual"]) == Decimal(checks[symbol]["calculated"])
              and Decimal(checks[symbol]["initial"]) == Decimal(initial), "Inventory mismatch")
    check(not api.get("/api/v5/trade/orders-pending"), "Pending orders after run")
    print(f"AUDIT PASS parents={len(parents)} children={len(ids)} pending=0 positions=matched fills=matched")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--before", metavar="SYMBOL")
    args = parser.parse_args()
    api = StrategyAudit()
    snapshot = args.directory / "before.json"
    if args.before:
        check(not api.get("/api/v5/trade/orders-pending"), "Pre-existing pending orders")
        with snapshot.open("x") as f:
            json.dump({args.before: str(position(api, args.before))}, f)
        return
    with (args.directory / "session.txt").open() as f:
        audit(api, f, json.loads(snapshot.read_text()))


if __name__ == "__main__":
    main()
