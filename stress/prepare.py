"""Check DTR1 and index lane A for deterministic two-lane playback."""
from collections import Counter, deque
from datetime import datetime, timezone
import json
from pathlib import Path
import struct
import sys

HEADER = struct.Struct("<qq6I")
EVENT = struct.Struct("<qQIII")
SECOND = 10**9


def records(path):
    last = 0
    with path.open("rb") as f:
        while raw := f.read(HEADER.size):
            t, wall, size, s, c, lane, tag, digest = HEADER.unpack(raw)
            if tag != 0x31525444 or size > 262144 or s >= 8 or lane >= 2 or c >= 6 or t < last:
                raise ValueError("invalid header or clock regression")
            last = t
            payload = f.read(size)
            value = 2166136261
            for b in raw[:36] + payload:
                value = ((value ^ b) * 16777619) & 0xffffffff
            if len(payload) != size or digest != value:
                raise ValueError(f"bad checksum at {f.tell()}")
            yield t, wall, s, c, lane, payload


def event(out, t, s, c, raw):
    row, = json.loads(raw)["data"]
    seq = int(row["tradeId" if c == 3 else "seqId"])
    out.write(EVENT.pack(t, seq, s, c, len(raw)))
    out.write(raw)


def write(path, frames, start, duration):
    # Bootstrap snapshots at the cut, preserving the captured delta chain.
    levels, latest, previous = {}, {}, {}
    count = Counter()
    with path.open("xb") as out:
        out.write(struct.pack("<q", duration))
        for t, s, c, raw in frames:
            if t >= start + duration:
                break
            if c == 1:
                obj = json.loads(raw)
                row, = obj["data"]
                snapshot = obj["action"] == "snapshot"
                if not snapshot and previous.get(s) != row["prevSeqId"]:
                    raise ValueError(f"broken chain for {s} at {t}")
                previous[s] = row["seqId"]
            if t < start:
                if c == 1:
                    if snapshot:
                        levels[s] = {"asks": {}, "bids": {}}
                    for side, book in levels[s].items():
                        for change in row[side]:
                            if float(change[1]):
                                book[change[0]] = change
                            else:
                                book.pop(change[0], None)
                    latest[s, c] = obj
                elif c != 3:
                    latest[s, c] = raw
                continue
            if latest:
                if len(latest) != 24:
                    raise ValueError("incomplete bootstrap")
                for (symbol, channel), value in sorted(latest.items()):
                    if channel == 1:
                        value["action"] = "snapshot"
                        first = value["data"][0]
                        first.update(prevSeqId=-1, checksum=0)
                        for side, book in levels[symbol].items():
                            keys = sorted(book, key=float, reverse=side == "bids")
                            first[side] = [book[k] for k in keys[:400]]
                        value = json.dumps(value, separators=(",", ":")).encode()
                    event(out, 0, symbol, channel, value)
                latest.clear()
            event(out, t-start, s, c, raw)
            count[c] += 1
    print(path, "lane A excluding bootstrap", sorted(count.items()))


def prepare(path):
    start = end = peak = high = 0
    frames, window = [], deque()
    count = Counter()
    for t, wall, s, c, lane, raw in records(path):
        if c >= 4:
            print(c, datetime.fromtimestamp(wall / SECOND, timezone.utc), t)
            if c == 4 and not start:
                start = t
            elif c == 5 and start and not end:
                end = t
            else:
                raise ValueError("bad capture window")
        elif b'"data":' in raw:
            if not lane:
                frames.append((t, s, c, raw))
            if start and not end and t < start + 600*SECOND:
                count[c] += 1
                window.append(t)
                while t - window[0] >= 60*SECOND:
                    window.popleft()
                if len(window) > high:
                    high, peak = len(window), max(start, t-60*SECOND+1)
    if not start or end-start < 600*SECOND:
        raise ValueError("missing full capture")
    print("both", sorted(count.items()), sum(count.values()), "peak", high, (peak-start)/SECOND)
    write(path.with_suffix(".full"), frames, start, 600*SECOND)
    write(path.with_suffix(".peak"), frames, peak, 60*SECOND)


if __name__ == "__main__":
    prepare(Path(sys.argv[1]))
