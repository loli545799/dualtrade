"""Reduce a completed loopback run. Times are ns, rates are per second."""
import argparse
from collections import Counter
from itertools import groupby
import json
import math
from pathlib import Path
from statistics import median
import struct

SAMPLE = struct.Struct("<qqQIIII")
WRITE = struct.Struct("<4qII")
ARRIVAL = struct.Struct("<q4I")
P = (500, 990, 999)


def rows(path, layout):
    with path.open("rb") as f:
        while block := f.read(layout.size*4096):
            yield from layout.iter_unpack(block)


def quantiles(values):
    values = sorted(values)
    return [values[(len(values)*p+999)//1000-1] if values else 0 for p in P]


def fields(text, prefix):
    return [dict(token.split("=", 1) for token in line.split() if "=" in token)
            for line in text.splitlines() if line.startswith(prefix)]


def aligned(sends, quotes):
    # Match the exact copy accepted by the merger, never whichever was sent first.
    index = {}
    for first, last, seq, sym, channel, source, size in quotes:
        key = (seq, sym, channel, source)
        if key in index or last<first:
            raise ValueError(f"invalid quote {key}")
        index[key] = first, last
    for begin, end, seq, sym, channel, source, size in sends:
        pair = index.pop((seq, sym, channel, source), None)
        if pair is None:
            continue
        t0, t2 = pair
        if begin>t0 or end<begin:
            raise ValueError("inconsistent monotonic clocks")
        yield begin, t0, t2, end
    if index:
        raise ValueError(f"missing {len(index)} sends")


def growing(parts):
    return len(parts)==4 and all(a<b for a, b in zip(parts, parts[1:])) and parts[-1]>2*parts[0]


def knee(series):
    # One median per configuration. Require a majority for a rising backlog.
    baseline = median(x["total"][1] for x in series["1"])
    for key in sorted(series, key=lambda m: math.inf if m=="max" else float(m)):
        group = series[key]
        if (median(x["total"][1] for x in group)>2*baseline or
                2*sum(growing(x["quarters"]) for x in group)>len(group)):
            return key
    return None


def queue_stats(events, start, elapsed):
    # Time from first queued send (>=1 ms) to first subsequent quote
    # with <100 us queueing. Right-censored intervals are reported separately.
    pending = None
    watermark = 0
    episodes, quarters = [], [[], [], [], []]
    wait, local, total, tls = [], [], [], []
    for begin, t0, t2, end in events:
        delay = t0-begin
        wait.append(delay)
        local.append(t2-t0)
        total.append(t2-begin)
        tls.append(end-begin)
        quarters[min(3, max(0, (begin-start)*4//elapsed))].append(delay)
        # Different sockets may drain out of send order. A fast quote
        # cannot close the interval before every older quote has arrived.
        watermark=max(watermark,t0)
        if delay>=1000000 and pending is None:
            pending=begin
        elif delay<100000 and pending is not None and t0==watermark:
            episodes.append(t0-pending)
            pending=None
    return dict(n=len(wait), wait=quantiles(wait), local=quantiles(local),
                total=quantiles(total), tls=quantiles(tls), worst=max(wait, default=0),
                quarters=[int(median(q)) if q else 0 for q in quarters],
                episodes=len(episodes), clear_ns=max(episodes, default=0), open=pending is not None)


def writes(folder, session, start, end):
    head, cancel, waits, batches = [], [], [], Counter()
    unfinished = 0
    for file in session.glob("*.writes"):
        for sent, group in groupby(rows(file, WRITE), key=lambda r: (r[1], r[4])):
            count = 0
            for queued, initiated, done, blocked, symbol, remove in group:
                if not initiated or not done:
                    unfinished+=1
                if not start<=initiated<end:
                    continue
                head.append(initiated-queued)
                if remove:
                    cancel.append(initiated-queued)
                if blocked:
                    waits.append(blocked)
                count+=1
            if count:
                batches[count]+=1
    received=[0, 0]
    sizes=Counter()
    per_second=Counter()
    for t, symbol, action, n, code in rows(folder/"orders.bin", ARRIVAL):
        if start<=t<end:
            received[action]+=n
            sizes[n]+=1
            per_second[(t-start)//10**9]+=n
    seconds=(end-start)*1e-9
    return dict(sent=len(head), write=quantiles(head), cancel=quantiles(cancel), waits=len(waits),
                token=quantiles(waits), max_wait=max(waits, default=0), batch=batches,
                arrive_batch=sizes, mean_batch=sum(received)/max(1, sum(sizes.values())),
                batch_q=quantiles(sizes.elements()), peak=max(per_second.values(), default=0),
                arrive=[round(n/seconds, 2) for n in received], incomplete=unfinished)


def journal(session):
    path=session/"demo.journal"
    if not path.exists():
        return 0
    reserved=set()
    with path.open() as f:
        for line in f:
            _, _, _, key, event, _=line.split()
            if event=="reserved":
                if key in reserved:
                    raise ValueError("duplicate reservation")
                reserved.add(key)
            elif event!="unknown":
                reserved.remove(key)
    return len(reserved)


def utilization(before, after):
    result=[]
    for i in range(4):
        key=f"cpu{i}"
        # Linux guest and guest_nice are included in user and nice.
        delta=[b-a for a,b in zip(before[key][:8], after[key][:8])]
        total=sum(delta)
        if len(delta)!=8 or total<=0:
            raise ValueError("invalid CPU window")
        result.append(round(100*(total-delta[3]-delta[4])/total, 3))
    return result


def validate(folder, result, server, client):
    config=result["config"]
    if not config["exit"]:
        risk,=result["risk"]
        if risk["admitted"]!=risk["closed"] or result["unresolved"]:
            raise RuntimeError("unresolved risk or journal")
        if len(result["workers"])!=2 or result["lost"]:
            raise RuntimeError("incomplete delivery")
        if not folder.name.startswith("R4-") and result["allocations"]:
            raise RuntimeError("allocation detected")
    if "partial" in config and not any(int(w["recoveries"]) for w in result["workers"]):
        raise RuntimeError("no batch recovery observed")
    if "duplicate" in config and "faults=0 " in server:
        raise RuntimeError("no duplicate push observed")
    if "cut" in config and ("CUT " not in server or "UNRESOLVED" not in client or "51603" not in client
                             or result["unresolved"]!=client.count("UNRESOLVED")):
        raise RuntimeError("missing unresolved cut")
    if folder.name.startswith("overload.") and ("50011=0 " in server or "50011" not in client):
        raise RuntimeError("expected throttling")


def summarize(folder):
    config=json.loads((folder/"config.json").read_text())
    session,=folder.glob("session-*")
    server=(folder/"server.log").read_text()
    client=(folder/"client.log").read_text()
    workers=sorted(fields(client,"WORKER "), key=lambda x: int(x["lane"]))
    sends,=fields(server,"SENDS ")
    check,=fields(server,"PASS invariants")
    result=dict(config=config, invariant=check, workers=workers, unresolved=journal(session),
                minutes=fields(client,"MINUTE "),risk=fields(client,"RISK "),
                allocations=sum(int(w["allocations"]) for w in workers),
                elapsed=config["ended"]-config["started"])
    if "commit" in config:
        result["machine"]=utilization(config["cpu_start"],config["cpu_end"])
        result["window"]=utilization(config["window_start"],config["window_end"])
    if config["exit"]:
        if config.get("rate_check"):
            edge,=(fields(server,"PEER_CLOSED ") or fields(server,"REPLAY "))
            start,end=int(edge["start"]),int(edge["end"])
            result["seconds"]=(end-start)*1e-9
            result.update(writes(folder,session,start,end))
        result["errors"]=[s for s in client.splitlines() if s.startswith(("FAIL", "ABORT"))]
        validate(folder,result,server,client)
        return result
    replay,=fields(server,"REPLAY ")
    start,end=int(replay["start"]),int(replay["end"])
    seconds=(end-start)*1e-9
    recv=[int(w["frames"]) for w in workers]
    pct=[round(float(w["cpu_s"])*100/seconds, 3) for w in workers]
    lost=int(sends["count"])-sum(recv)+int(sends["loss"])+sum(int(w["lost"]) for w in workers)
    data=aligned(rows(folder/"market.dtsend", SAMPLE),
                 (row for f in session.glob("*.dtquote") for row in rows(f, SAMPLE)))
    result.update(queue_stats(data, start, end-start))
    block,=fields(client,"BLOCK ALL ")
    if result["n"]!=int(block["quotes"]):
        raise ValueError("quote accounting")
    result.update(seconds=seconds, cpu=pct, server_cpu=round(float(replay["cpu_s"])*100/seconds, 3),
                  rate=round(sum(recv)/seconds, 1), per_lane=[round(n/seconds,1) for n in recv],
                  lost=lost, possible=int(block["possible"]), pct=float(block["pct"]))
    for key, segment in [("bound","block-bound"), ("depth","depth-handler")]:
        group,=fields(client, "DIST ALL segment="+segment+" ")
        result[key]=[int(group["p"+str(p)]) for p in [50, 99, 999]]
    if config.get("mode","read")!="read":
        result.update(writes(folder, session, start, end))
    rss=[(int(t), int(k)) for t, k in
         (line.split() for line in (folder/"client.rss").read_text().splitlines())]
    result["rss_kib"]=[max((k for t,k in rss if a<=t<a+60000000000 and t<end), default=0)
                       for a in range(start,end-1000000000,60000000000)]
    validate(folder,result,server,client)
    return result


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("pattern", nargs="?", default="*")
    parser.add_argument("--legacy-five",type=Path,help="add archived 5x summaries to knee calculation")
    args=parser.parse_args()
    series={"delta":{}, "five":{}}
    for folder in sorted(args.root.glob(args.pattern)):
        if not (folder/"complete").exists():
            continue
        result=summarize(folder)
        (folder/"summary.json").write_text(json.dumps(result, indent=2))
        if folder.name.startswith("R1-"):
            _,depth,m=folder.name.split(".")[0].split("-")
            series[depth].setdefault(m, []).append(result)
        print(folder.name, {k:result[k] for k in
              ("rate", "total", "quarters", "pct", "arrive", "write", "cancel", "unresolved", "lost")
              if k in result})
    if args.legacy_five:
        for depth in series:
            series[depth]["5"]=[json.loads((args.legacy_five/f"R1-{depth}-5.{r}"/"summary.json").read_text())
                                for r in (1,2,3)]
    for depth, groups in series.items():
        if "1" in groups:
            print(depth, "knee", knee(groups))


if __name__=="__main__":
    main()
