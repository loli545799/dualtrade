"""Check transitive local includes using the same C++ compiler as the build."""
from pathlib import Path
import shlex
import subprocess
import sys


def dependencies(compiler, header):
    root = Path(__file__).resolve().parents[2]
    output = subprocess.check_output(
        [compiler, "-std=c++20", "-MM", "-Iinclude", "-Isrc", "-x", "c++", "-"],
        input=f"#include <{header}>\n", cwd=root, text=True,
    )
    return {Path(p).as_posix() for p in shlex.split(output.replace("\\\n", " "))[1:]}


def main():
    forbidden = (
        "src/adapters/", "src/infra/network/", "strategies/", "include/dualtrade/network",
        "include/dualtrade/builtin.hpp", "include/dualtrade/exchange.hpp",
        "include/dualtrade/gateway.hpp", "include/dualtrade/ws_orders.hpp",
    )
    for header in (
        "dualtrade/market/book.hpp", "dualtrade/trading/oms.hpp", "dualtrade/risk/checks.hpp",
        "dualtrade/runtime/workers.hpp", "dualtrade/strategy.hpp", "strategy/strategy_engine.hpp",
    ):
        paths = dependencies(sys.argv[1], header)
        if not any(p.endswith(header) for p in paths):
            raise SystemExit(f"missing dependency information for {header}")
        bad = sorted(p for p in paths if p.startswith(forbidden))
        if bad:
            raise SystemExit(f"{header} pulled in concrete transport or strategy code {bad}")


if __name__ == "__main__":
    main()
