"""Command line entry point: ``python -m broker.cli <bench|drill|demo>``."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

from .report import build_drill_markdown, write_reports
from .runner import run_benchmark, run_drill
from .workload import build_workload


def _bench_workload_size(args: argparse.Namespace) -> tuple[int, int]:
    if args.quick:
        return 16, 24
    return args.keys, args.per_key


def _cmd_bench(args: argparse.Namespace) -> int:
    t0 = time.perf_counter()
    n_keys, per_key = _bench_workload_size(args)
    # Derive the report header from the exact fault plan the runner replays
    # (run_benchmark builds the same Workload with these parameters).
    meta_wl = build_workload(seed=args.seed, n_keys=n_keys, per_key=per_key)
    fc = meta_wl.fault.fault_counts()
    results = run_benchmark(
        n_keys=args.keys, per_key=args.per_key, seed=args.seed,
        repeats=args.repeats, quick=args.quick, work_root=args.work_root)
    wl_meta = {
        "seed": args.seed,
        "n_keys": n_keys,
        "per_key": per_key,
        "events": n_keys * per_key,
        "partitions": max(4, n_keys // 6),
        "prefetch": 8,
        "fail_before": fc["producer_before_commit_failures"],
        "fail_after": fc["producer_after_commit_failures"],
        "late_ack": fc["late_ack_messages"],
        "crash_after": f"batch-start crash at batch "
                       f"{meta_wl.fault.crash_after // 8 + 1} "
                       f"(handler-point {meta_wl.fault.crash_after}, ~28%)",
    }
    json_path, md_path = write_reports(results, wl_meta, out_dir=args.out)
    print(f"\n报告已写入: {md_path}")
    print(f"原始指标:   {json_path}")
    print(f"总耗时: {time.perf_counter() - t0:.1f}s\n")
    for r in results:
        status = "OK " if r.ok else "FAIL"
        print(f"[{status}] {r.strategy:6s} {r.label}: "
              f"migration={r.timeline_ms.get('migration_wall_ms')}ms "
              f"produce_block_total={r.metrics.get('produce_wait_total_ms')}ms "
              f"max={r.metrics.get('produce_wait_max_ms')}ms "
              f"gate_max={r.metrics.get('key_gate_wait_max_ms', 0)}ms "
              f"redeliver={r.delivery.get('redeliveries')} "
              f"dup_proc={r.delivery.get('duplicate_processed')} "
              f"audit_ok={r.audit.get('ok')} reconcile_ok={r.reconcile.get('ok')}")
        if not r.ok:
            print(f"    ERROR: {r.error}")
    return 0 if all(r.ok for r in results) else 1


def _cmd_drill(args: argparse.Namespace) -> int:
    drill = run_drill(workdir=args.workdir)
    for line in drill["log"]:
        print(line)
    print("\n=== drill result ===")
    print(json.dumps({k: v for k, v in drill.items() if k != "log"},
                     ensure_ascii=False, indent=2, default=str))
    if args.write_report:
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        (out / "drill_report.md").write_text(
            build_drill_markdown(drill), encoding="utf-8")
        (out / "drill_metrics.json").write_text(
            json.dumps(drill, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8")
        print(f"\n演练报告已写入 {out / 'drill_report.md'}")
    ok = drill["audit"]["ok"] and drill["reconcile_ok"] and \
        drill["final_migration_status"] == "done"
    return 0 if ok else 1


def _cmd_demo(args: argparse.Namespace) -> int:
    print("=" * 72)
    print("本地有序主题拆分代理 —— 快速演示（quick A/B + 重启演练）")
    print("=" * 72)
    args.quick = True
    args.repeats = 1
    rc = _cmd_bench(args)
    print("\n" + "=" * 72)
    print("韧性演练")
    print("=" * 72)
    dargs = argparse.Namespace(workdir=None, write_report=True, out=args.out)
    rc2 = _cmd_drill(dargs)
    return 0 if rc == 0 and rc2 == 0 else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="broker", description="Local ordered-topic split broker + migration A/B")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_bench = sub.add_parser("bench", help="run drain vs key-segment benchmark")
    p_bench.add_argument("--keys", type=int, default=48)
    p_bench.add_argument("--per-key", type=int, default=48)
    p_bench.add_argument("--seed", type=int, default=20261203)
    p_bench.add_argument("--repeats", type=int, default=2)
    p_bench.add_argument("--quick", action="store_true",
                         help="small fast smoke run (16x24, 1 repeat)")
    p_bench.add_argument("--out", default="reports")
    p_bench.add_argument("--work-root", default="var/bench")
    p_bench.set_defaults(func=_cmd_bench)

    p_drill = sub.add_parser("drill", help="restart/takeover/late-ack drill")
    p_drill.add_argument("--workdir", default=None)
    p_drill.add_argument("--write-report", action="store_true")
    p_drill.add_argument("--out", default="reports")
    p_drill.set_defaults(func=_cmd_drill)

    p_demo = sub.add_parser("demo", help="quick bench + drill walkthrough")
    p_demo.add_argument("--out", default="reports")
    p_demo.set_defaults(func=_cmd_demo)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
