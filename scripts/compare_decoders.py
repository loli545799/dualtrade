"""Alternate two Release builds on one CPU and check decoder acceptance thresholds."""
import argparse
import hashlib
import os
import statistics
import subprocess
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path


def fields(line):
    return dict(pair.split('=', 1) for pair in line.split() if '=' in pair)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dom', type=Path)
    parser.add_argument('scan', type=Path)
    parser.add_argument('--cpu', type=int, default=2)
    parser.add_argument('--data', type=Path, default=Path('tests/data'))
    parser.add_argument('--only', choices=('all', 'bbo', 'books'), default='all')
    args = parser.parse_args()
    os.sched_setaffinity(0, {args.cpu})
    print(datetime.now(timezone.utc).isoformat(), 'CPU', args.cpu, 'rounds 5')
    print(next(line for line in Path('/proc/cpuinfo').read_text().splitlines() if line.startswith('model name')))
    builds = [('dom', args.dom), ('scan', args.scan)]
    cases = {}
    if args.only != 'books':
        cases['bbo'] = ['tick_bench']
    if args.only != 'bbo':
        for product, symbol in [('spot', 'BTC-USDT'), ('swap', 'BTC-USDT-SWAP')]:
            cases[product] = ['burst_bench', '--levels', 'okx-'+product, args.data / (symbol+'.tsv')]
    for tag, build in builds:
        for exe in sorted({command[0] for command in cases.values()}):
            binary = build / exe
            print(tag, binary, hashlib.sha256(binary.read_bytes()).hexdigest())
    hashes = defaultdict(set)
    samples = defaultdict(list)
    for i in range(5):
        for name, command in cases.items():
            for tag, build in builds[::1 if i % 2 == 0 else -1]:
                print('RUN', i+1, tag, name, flush=True)
                result = subprocess.check_output([build / command[0], *command[1:]],
                                                 env={'PATH': os.defpath}, text=True)
                print(result, end='')
                for line in result.splitlines():
                    row = fields(line)
                    if 'hash' in row:
                        hashes[name].add(row['hash'])
                    if line.startswith('OFFLINE') and row['allocations'] != '0':
                        raise ValueError(line)
                    if line.startswith('TICK'):
                        if row['n'] != '100000':
                            raise ValueError(line)
                        segment = row['segment']
                    elif line.startswith('BURST'):
                        if row['samples'] != '2000' or row['calls'] != '0':
                            raise ValueError(line)
                        segment = line.split()[1]
                    else:
                        continue
                    samples[name, segment, tag].append((int(row['p50_ns']), int(row['p99_ns'])))
    failures = []
    for name in cases:
        if len(hashes[name]) != 1:
            raise ValueError('unequal hashes for '+name)
        parts = ('t0-t1', 't1-t2', 't0-t2') if name == 'bbo' else ('levels800', 'json800')
        for segment in parts:
            old, new = (samples[name, segment, tag] for tag, _ in builds)
            if len(old) != 5 or len(new) != 5:
                raise ValueError('incomplete comparison')
            p50, p99, a50, a99 = map(statistics.median, (*zip(*old), *zip(*new)))
            saving = 100*(p50-a50)/p50
            print(f'MEDIAN {name} {segment} dom_ns={p50}/{p99} scan_ns={a50}/{a99} p50_drop_pct={saving:.2f}')
            if segment in ('t0-t1', 'json800') and (a50*10 > p50*7 or (name == 'bbo' and a99 > p99)):
                failures.append((name, segment))
    if failures:
        raise SystemExit('threshold missed: '+repr(failures))


if __name__ == '__main__':
    main()
