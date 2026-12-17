"""Validate completed measurement windows and summarize equal-duration runs."""
import argparse
import statistics
from pathlib import Path

METRICS = ('p50', 'p90', 'p99', 'p999')
IDLE = ('idle-lt100us', 'idle-100us-1ms', 'idle-1-10ms', 'idle-10-100ms', 'idle-ge100ms')
BBO = ('t0-t1', 't1-t2', 't0-t2', 't2-t2e', 't0-t2e', 'bbo-wall')
BOOKS = ('depth-decode', 'depth-apply', 'depth-total', 'rows', 'book-wall')
SYMBOLS = ('BTC', 'ETH', 'SOL', 'XRP', 'DOGE', 'ADA', 'LINK', 'LTC')


def require(valid, why):
    if not valid:
        raise ValueError(why)


def fields(line):
    return dict(pair.split('=', 1) for pair in line.split() if '=' in pair)


def read(path, mode):
    rows = path.read_text().splitlines()
    single = mode == 'btc'
    expected = {base+'-USDT-SWAP' for base in (SYMBOLS[:1] if single else SYMBOLS)}
    workers = 1 if single else 2
    args = next(line.split()[1:] for line in rows if line.startswith('RUN '))
    require('--shadow' in args and '--live-data' in args and '--dual' in args, 'unexpected command')
    require(args[args.index('--cpus')+1] == ('2' if single else '1,2')
            if mode != 'free' else '--cpus' not in args, 'unexpected affinity')
    header, = [fields(line) for line in rows if line.startswith('SHADOW ')]
    require(header == dict(symbols=str(len(expected)), workers=str(workers), sources='2',
                           pinned=str(int(mode != 'free')), seconds='600', submitted='0'), 'incomplete run')
    starts = [fields(line) for line in rows if line.startswith('START worker=')]
    require(len(starts) == workers and len({r['start_ns'] for r in starts}) == 1, 'mixed start times')
    if mode != 'free':
        require(all(int(r['cpu']) == (2 if single else int(r['worker'])+1) for r in starts), 'wrong CPU')
    cpu = {int(fields(line)['worker']): fields(line) for line in rows if line.startswith('WORKER ')}
    require(set(cpu) == set(range(workers)), 'missing worker')
    require(all(int(r['seconds']) == 600 for r in cpu.values()), 'incomplete CPU accounting')
    summaries = {line.split()[1]: fields(line) for line in rows if line.startswith('SYMBOL ')}
    require(set(summaries) == expected, 'unexpected symbol set')
    by_symbol = {s: {} for s in expected | {'ALL'}}
    for line in rows:
        if not line.startswith('DIST '):
            continue
        values = fields(line)
        name = values.pop('segment')
        target = by_symbol[line.split()[1]]
        require(name not in target, 'duplicate distribution')
        target[name] = {key: int(value) for key, value in values.items()}
    for symbol, data in by_symbol.items():
        require(set(data) == set(BBO+BOOKS+IDLE), 'missing distributions')
        for section in (BBO, BOOKS):
            counts = {data[key]['n'] for key in section}
            require(len(counts) == 1 and min(counts) > 0, 'missing data')
        n = data['t0-t2']['n']
        require(sum(data[key]['n'] for key in IDLE) == n, 'idle classification mismatch')
        if symbol != 'ALL':
            r = summaries[symbol]
            require(int(r['ticks']) == n and int(r['books']) == data['rows']['n'], 'frame count mismatch')
            require(not any(int(r[key]) for key in ('failed', 'gaps', 'reconnects')), 'stream interrupted')
        else:
            for key in data:
                require(data[key]['n'] == sum(by_symbol[s][key]['n'] for s in expected), 'merge mismatch')
    paired = {(r.split()[1], fields(r)['channel']): fields(r) for r in rows if r.startswith('DUAL ')}
    require(set(paired) == {(s, c) for s in expected for c in ('bbo-tbt', 'books')}, 'missing twin')
    require(all(int(v['paired']) for v in paired.values()), 'no paired data')
    for channel in ('bbo-tbt', 'books'):
        for symbol in expected:
            r = paired[symbol, channel]
            require(abs(float(r['first0_pct'])+float(r['first1_pct'])-100) < 0.01, 'invalid win rates')
    inputs, = [fields(line) for line in rows if line.startswith('INPUT ALL ')]
    return by_symbol['ALL'], cpu, inputs


def summarize(files, mode):
    samples, workers, counters = zip(*(read(path, mode) for path in files))
    for key in (*BBO, *IDLE, *BOOKS):
        values = [s[key] for s in samples if s[key]['n']]
        print(key, 'n', sum(v['n'] for v in values), 'windows', len(values),
              *(statistics.median(v[q] for v in values) if values else 'NA' for q in METRICS),
              max((v['max'] for v in values), default='NA'))
    for i in workers[0]:
        print('worker', i, 'CPU_pct', statistics.median(float(w[i]['cpu_pct']) for w in workers))
    print('input_totals', {k: sum(int(r[k]) for r in counters) for k in counters[0]})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('series', choices=('baseline', 'candidate'))
    args = parser.parse_args()
    for mode in (('free', 'pinned', 'btc') if args.series == 'baseline' else ('pinned',)):
        print(args.series, mode, 'ns except rows, median of nonempty windows, p50 p90 p99 p999 max')
        files = [args.directory / f'{args.series}-{mode}-{i}.txt' for i in range(1, 4)]
        summarize(files, mode)


if __name__ == '__main__':
    main()
