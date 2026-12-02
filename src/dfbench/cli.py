"""Command-line entry point: ``uv run dfbench <command>``."""

from __future__ import annotations

import argparse
import logging
import sys

from dfbench.config import Settings
from dfbench.engines import ENGINE_NAMES


def main(argv: list[str] | None = None) -> int:
    """Parse arguments and dispatch to a command.

    Args:
        argv: Arguments (defaults to ``sys.argv[1:]``).

    Returns:
        Process exit code.
    """
    p = argparse.ArgumentParser(prog="dfbench", description=__doc__)
    p.add_argument("--sf", type=int, default=1, help="TPC-H scale factor (default 1)")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("datagen", help="generate TPC-H Parquet with tpchgen-cli")
    g.add_argument("--force", action="store_true")
    sub.add_parser("load-raw", help="load generated Parquet into raw.* Iceberg tables")
    sub.add_parser("setup-jars", help="download Iceberg + Comet jars for Spark")

    t = sub.add_parser("tpch", help="run the 22 TPC-H queries")
    t.add_argument("--engine", choices=ENGINE_NAMES, required=True)
    t.add_argument("--runs", type=int, default=3)
    t.add_argument("--warmup", type=int, default=1)
    t.add_argument("--queries", nargs="*", help="subset, e.g. q01 q18")

    lk = sub.add_parser("lakehouse", help="rebuild models + marts, timed per table")
    lk.add_argument("--engine", choices=ENGINE_NAMES, required=True)
    lk.add_argument("--runs", type=int, default=3)
    lk.add_argument("--only", nargs="*", help="subset of tables")

    v = sub.add_parser("validate", help="compare TPC-H answers across engines")
    v.add_argument("--reference", default="spark")
    sub.add_parser("report", help="write summary tables and figures")

    d = sub.add_parser("distributed", help="run the mini distributed engine prototype")
    d.add_argument("--workers", type=int, default=4)

    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = Settings(scale_factor=args.sf)

    if args.cmd == "datagen":
        from dfbench.setup import generate_data

        generate_data(settings, force=args.force)
    elif args.cmd == "load-raw":
        from dfbench.setup import load_raw

        load_raw(settings)
    elif args.cmd == "setup-jars":
        from dfbench.setup import download_jars

        download_jars(settings)
    elif args.cmd == "tpch":
        from dfbench.bench import run_tpch

        print(run_tpch(settings, args.engine, args.runs, args.warmup, args.queries))
    elif args.cmd == "lakehouse":
        from dfbench.bench import run_lakehouse

        print(run_lakehouse(settings, args.engine, args.runs, args.only))
    elif args.cmd == "validate":
        from dfbench.validate import validate

        rows = validate(settings, args.reference)
        bad = [r for r in rows if r[2] != "ok"]
        for eng, q, verdict in rows:
            print(f"{eng:12s} {q}  {verdict}")
        print(f"\n{len(rows) - len(bad)}/{len(rows)} match")
        return 1 if bad else 0
    elif args.cmd == "report":
        from dfbench.analyze import report

        print(report(settings))
    elif args.cmd == "distributed":
        from dfbench.distributed.coordinator import run_demo

        run_demo(settings, workers=args.workers)
    return 0


if __name__ == "__main__":
    sys.exit(main())
