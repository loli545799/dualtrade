"""Run one offline child. Retry only identified failures before main."""
import os
import subprocess
import sys


def run(cmd, data=None):
    env = {"PATH": os.defpath, "TSAN_OPTIONS": "halt_on_error=1"}
    if "TMPDIR" in os.environ:
        env["TMPDIR"] = os.environ["TMPDIR"]
    debug = ["gdb", "--nx", "--nh", "--batch", "--return-child-result",
             "-ex", "set disable-randomization off", "-ex", "set startup-with-shell off",
             "-ex", "set auto-load off", "-ex", "set print thread-events off", "-ex", "run",
             "-ex", "python if gdb.selected_thread(): gdb.execute('bt 12')", "--args"]
    for _ in range(64):
        result = subprocess.run(debug + cmd, input=data, env=env, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT)
        out = result.stdout
        if b"WARNING: ThreadSanitizer" in out:
            raise RuntimeError(out.decode(errors="replace"))
        if b"FATAL: ThreadSanitizer: unexpected memory mapping" in out:
            continue
        if all(s in out for s in (b"SIGSEGV", b"__sanitizer::internal_mmap",
                                  b"__tsan::InitializeAllocator", b"_dl_init")):
            continue
        return result
    raise RuntimeError("TSan failed to start after 64 attempts")


if __name__ == "__main__":
    child = run(sys.argv[1:], sys.stdin.buffer.read())
    sys.stdout.buffer.write(child.stdout)
    sys.exit(child.returncode)
