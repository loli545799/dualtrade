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
    paths = shlex.split(output.replace("\\\n", " "))[1:]
    # Resolve relative includes before checking the module they belong to.
    files = ((root / p).resolve() for p in paths)
    return {p.relative_to(root).as_posix() for p in files if root in p.parents}


def main():
    forbidden = (
        "src/adapters/", "src/infra/network/", "strategies/", "include/dualtrade/network",
        "include/dualtrade/builtin.hpp", "include/dualtrade/exchange.hpp",
        "include/dualtrade/gateway.hpp", "include/dualtrade/ws_orders.hpp",
    )
    for header in (
        "dualtrade/core/types.hpp", "dualtrade/market/book.hpp", "dualtrade/trading/order_state.hpp",
        "dualtrade/trading/oms.hpp", "dualtrade/risk/checks.hpp", "dualtrade/trading/order_factory.hpp",
        "dualtrade/runtime/workers.hpp", "dualtrade/strategy.hpp", "strategy/strategy_engine.hpp",
    ):
        paths = dependencies(sys.argv[1], header)
        if not any(p.endswith(header) for p in paths):
            raise SystemExit(f"missing dependency information for {header}")
        blocked = forbidden
        if header in ("dualtrade/core/types.hpp", "dualtrade/trading/order_state.hpp"):
            blocked += ("include/dualtrade/market", "include/dualtrade/risk/", "include/dualtrade/execution.hpp")
        if header == "dualtrade/market/book.hpp":
            blocked += ("include/dualtrade/trading/", "include/dualtrade/risk/")
        bad = sorted(p for p in paths if p.startswith(blocked))
        if bad:
            raise SystemExit(f"{header} pulled in forbidden dependencies {bad}")


if __name__ == "__main__":
    main()
