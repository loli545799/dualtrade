"""No credentials, no requests and no test account."""
from contextlib import redirect_stdout
from io import StringIO
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from audit_strategy import audit

SYMBOL = "BTC-USDT-SWAP"
CID = "dt" + "a" * 24
LINES = [
    f"PARENT {SYMBOL} id=1 quantity=1 status=filled working=0 filled=1 children=1",
    f"CHILD {SYMBOL} id={CID} parent=1 side=buy status=filled filled=1",
    f"POSITION {SYMBOL} active=0 net=3",
    f"RECONCILE {SYMBOL} initial=2 calculated=3 actual=3 match=1",
]


class Fake:
    def __init__(self, pending=False):
        self.pending = pending

    def get(self, path):
        if path.startswith("/api/v5/account/positions?"):
            return [dict(instId=SYMBOL, posSide="net", pos="3")]
        if path == "/api/v5/trade/orders-pending":
            return [1] if self.pending else []
        assert path.startswith("/api/v5/trade/order?")
        return [dict(instId=SYMBOL, clOrdId=CID, side="buy", ordType="ioc",
                     state="filled", accFillSz="1", sz="1")]


with redirect_stdout(StringIO()) as output:
    audit(Fake(), LINES, {SYMBOL: "2"})
assert "AUDIT PASS" in output.getvalue()
for changed, pending in [(LINES, True), (LINES + [LINES[1]], False), (LINES[1:], False),
                         ([LINES[0].replace("quantity=1", "quantity=2")] + LINES[1:], False),
                         ([LINES[0].replace("filled=1", "filled=0")] + LINES[1:], False)]:
    try:
        audit(Fake(pending), changed, {SYMBOL: "2"})
    except SystemExit:
        continue
    raise RuntimeError("invalid audit passed")
