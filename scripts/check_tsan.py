"""Run offline TSan targets. Retry only diagnosed sanitizer startup failures."""
from pathlib import Path
import os
import subprocess
import shutil
import sys
import tempfile

tree = Path(sys.argv[1] if len(sys.argv) > 1 else 'build-tsan')
env = {'PATH': os.defpath, 'TSAN_OPTIONS': 'halt_on_error=1'}
gdb = shutil.which('gdb', path=os.defpath)
targets = [[name] for name in ('quota_test', 'record_test', 'runner_test', 'close_test', 'twin_test', 'tick_bench', 'hot_paths',
                                'ws_tests', 'concurrency_tests', 'warm_test', 'live_guard_test',
                                'runtime_boundary_test')]
targets.append(['control_test','tests/data/strategy.commands'])
targets.append(['regression_test', 'record_loss'])
cert_dir = tempfile.TemporaryDirectory()
key = str(Path(cert_dir.name) / 'key.pem')
cert = str(Path(cert_dir.name) / 'cert.pem')
subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                '-subj', '/CN=localhost', '-addext', 'subjectAltName=IP:127.0.0.1',
                '-keyout', key, '-out', cert], check=True, env=env, stderr=subprocess.DEVNULL)
targets.append(['queue_bench', cert, key, '5', 'batch'])
targets.append(['decoder_test', 'tests/data/bbo.jsonl', 'tests/data/books.jsonl'])
targets.append(['replay', '3', '12001', '400000', '8', '--hot', '--balance',
                '--burst', '48', '--batch', '--stall-us', '500'])
for name, *args in targets:
    cmd = [str(tree / name), *args]
    if gdb:
        cmd = [gdb, '--nx', '--nh', '--batch', '--return-child-result',
               '-ex', 'set disable-randomization off', '-ex', 'set startup-with-shell off',
               '-ex', 'set auto-load off', '-ex', 'set print thread-events off', '-ex', 'run',
               '-ex', 'python if gdb.selected_thread(): gdb.execute("bt 12")', '--args', *cmd]
    mappings = collisions = 0
    for attempt in range(1, 65):
        p = subprocess.run(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                           text=True, timeout=90)
        output = p.stdout
        if 'WARNING: ThreadSanitizer' in output:
            raise SystemExit(output)
        if p.returncode == 0 and (not gdb or 'exited normally' in output):
            print(name, 'PASS', 'attempts', attempt, 'mapping_errors', mappings,
                  'allocator_collisions', collisions, flush=True)
            break
        if 'FATAL: ThreadSanitizer: unexpected memory mapping' in output:
            mappings += 1
            continue
        if gdb and all(s in output for s in ('SIGSEGV', '__sanitizer::internal_mmap',
                                               '__tsan::InitializeAllocator', '_dl_init')):
            collisions += 1
            continue
        raise SystemExit(output or f'{name} unexplained exit {p.returncode}')
    else:
        raise SystemExit(f'{name} TSan failed to initialize')
