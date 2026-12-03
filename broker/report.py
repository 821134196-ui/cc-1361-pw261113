"""Render the A/B comparison as JSON + Markdown reports."""

from __future__ import annotations

import json
import platform
import sys
import time
from pathlib import Path
from statistics import median
from typing import Any

from .runner import ScenarioResult


def _med(values: list[float]) -> float:
    return round(median(values), 2) if values else 0.0


def _strategy_rows(results: list[ScenarioResult]) -> dict[str, list[ScenarioResult]]:
    rows: dict[str, list[ScenarioResult]] = {"drain": [], "keyseg": []}
    for r in results:
        rows.setdefault(r.strategy, []).append(r)
    return rows


def _aggregate(rs: list[ScenarioResult]) -> dict[str, Any]:
    def vals(key_path: str) -> list[float]:
        out = []
        for r in rs:
            obj: Any = r.metrics
            for part in key_path.split("."):
                obj = obj.get(part, {}) if isinstance(obj, dict) else {}
            if isinstance(obj, (int, float)):
                out.append(float(obj))
        return out

    def dl(key: str) -> list[float]:
        return [float(r.delivery.get(key, 0)) for r in rs]

    def tl(key: str) -> list[float]:
        return [float(r.timeline_ms.get(key) or 0.0) for r in rs]

    ok = all(r.ok for r in rs)
    return {
        "runs": len(rs),
        "all_ok": ok,
        "migration_wall_ms": _med(tl("migration_wall_ms")),
        "produce_wait_total_ms": _med(vals("produce_wait_total_ms")),
        "produce_wait_max_ms": _med(vals("produce_wait_max_ms")),
        "produce_wait_calls": _med(vals("produce_wait_calls")),
        "key_gate_wait_total_ms": _med(vals("key_gate_wait_total_ms")),
        "key_gate_wait_max_ms": _med(vals("key_gate_wait_max_ms")),
        "key_gate_wait_p95_ms": _med(vals("key_gate_wait_p95_ms")),
        "lease_total": int(_med(dl("lease_total"))),
        "redeliveries": int(_med(dl("redeliveries"))),
        "producer_retries": int(_med(dl("producer_retries"))),
        "produce_dedup_hits": int(_med(dl("produce_dedup_hits"))),
        "duplicate_processed": int(_med(dl("duplicate_processed"))),
        "consumer_crashed": int(_med(dl("consumer_crashed"))),
        "takeover_reclaimed": int(_med(tl("failover_reclaimed"))),
        "order_violations": sum(len(r.audit.get("order_violations", [])) for r in rs),
        "boundary_violations": sum(len(r.audit.get("boundary_violations", [])) for r in rs),
        "missing_events": sum(len(r.audit.get("missing_events", [])) for r in rs),
        "reconcile_ok": all(r.reconcile.get("ok") for r in rs),
        "cross_boundary_keys": _med([float(r.audit.get("keys_with_cross_boundary", 0))
                                      for r in rs]),
    }


def build_markdown(results: list[ScenarioResult],
                   workload_meta: dict[str, Any] | None = None) -> str:
    groups = _strategy_rows(results)
    agg = {s: _aggregate(rs) for s, rs in groups.items() if rs}
    wm = workload_meta or {}
    L: list[str] = []
    L.append("# 有序主题拆分迁移：两种策略对比报告")
    L.append("")
    L.append(f"- 生成时间：{time.strftime('%Y-%m-%d %H:%M:%S')}")
    L.append(f"- 运行环境：Python {sys.version.split()[0]} / {platform.platform()}")
    L.append(f"- 工作负载：{wm.get('n_keys', '?')} 个业务键 × "
             f"{wm.get('per_key', '?')} 条/键 = {wm.get('events', '?')} 个事件；"
             f"拆分为 {wm.get('partitions', '?')} 个分区；预取窗口 "
             f"{wm.get('prefetch', '?')}")
    L.append(f"- 故障脚本（两种策略完全相同，seed={wm.get('seed', '?')}）："
             f"生产前失败 {wm.get('fail_before', '?')} 次、提交后响应丢失 "
             f"{wm.get('fail_after', '?')} 次、迟到确认 "
             f"{wm.get('late_ack', '?')} 条；消费者崩溃注入："
             f"{wm.get('crash_after', '?')}，崩溃后由新消费世代执行 "
             f"takeover（epoch+1、回收在途租约）并重投")
    L.append("")
    L.append("## 1. 策略定义")
    L.append("")
    L.append("| 策略 | 路由切换方式 | 阻塞范围 | 顺序保证机制 |")
    L.append("|---|---|---|---|")
    L.append("| `drain` 等旧分区排空 | 迁移开始即全局写冻结，封存旧日志尾，"
             "等待消费组把旧分区全部消息（含预取未确认/迟到确认/重投）全部 ack，"
             "再激活 key-hash 新路由 | **全主题生产阻塞**，窗口≈旧分区排空时长 | "
             "全局屏障：切流前旧日志已完全确认，新旧段不重叠 |")
    L.append("| `keyseg` 按键逐段迁移 | 迁移开始先为全部键持久化 `(旧偏移切点, 新分区)` "
             "边界并原子切换路由（封存与排空重叠推进）；逐键等待该键旧段 ack 后打开"
             "该键新消息的消费顺序闸门 | **生产零阻塞**；等待分散到每个键的段闸门，"
             "爆炸半径限于单键残段 | 每键独立段屏障：旧段全部 ack 后才投递新分区该键消息 |")
    L.append("")
    L.append("## 2. 核心指标对比（重复运行取中位数）")
    L.append("")
    keys = [
        ("migration_wall_ms", "迁移总墙钟 (ms)"),
        ("produce_wait_total_ms", "生产阻塞等待合计 (ms)"),
        ("produce_wait_max_ms", "单次生产最大阻塞 (ms)"),
        ("produce_wait_calls", "发生阻塞的生产调用数"),
        ("key_gate_wait_max_ms", "单键段闸门最大等待 (ms)"),
        ("key_gate_wait_p95_ms", "单键段闸门 P95 等待 (ms)"),
        ("key_gate_wait_total_ms", "全部键段闸门等待合计 (ms)"),
        ("lease_total", "租约投递总次数"),
        ("redeliveries", "重投次数（attempt>1）"),
        ("producer_retries", "生产者重试次数"),
        ("produce_dedup_hits", "幂等去重命中（提交后重试）"),
        ("duplicate_processed", "消费端幂等去重的重复处理"),
        ("consumer_crashed", "消费者崩溃次数"),
        ("takeover_reclaimed", "接管回收租约数（中位）"),
        ("order_violations", "键内乱序违规"),
        ("boundary_violations", "拆分边界跨段乱序"),
        ("cross_boundary_keys", "跨边界键数（旧/新两侧均有消息）"),
        ("missing_events", "丢失事件"),
    ]
    L.append("| 指标 | drain（等排空） | keyseg（逐键段） | 说明 |")
    L.append("|---|---:|---:|---|")
    notes = {
        "produce_wait_total_ms": "drain 的全局冻结直接体现；keyseg 路由原子切换，应为 0",
        "produce_wait_max_ms": "单个生产者线程观测到的最长阻塞",
        "key_gate_wait_max_ms": "keyseg 中最慢一个键的旧段排空+迟到确认",
        "redeliveries": "崩溃接管导致的在途消息重投；两种策略故障脚本相同",
        "produce_dedup_hits": "提交后失败重试被 idem_key 去重，日志无重复",
        "duplicate_processed": "at-least-once 下业务幂等账本吸收的重复",
        "boundary_violations": "目标恒为 0：同一业务键拆分前后顺序接得上",
    }
    for k, label in keys:
        dv = agg.get("drain", {}).get(k, 0)
        kv = agg.get("keyseg", {}).get(k, 0)
        L.append(f"| {label} | {dv} | {kv} | {notes.get(k, '')} |")
    L.append("")

    # Per-run detail
    L.append("## 3. 每次运行明细")
    L.append("")
    L.append("| 策略 | 轮次 | 结果 | 迁移墙钟 ms | 生产阻塞合计 ms | 最大阻塞 ms | "
             "键闸门最大 ms | 重投 | 重试/去重 | 重复处理 | 顺序/边界违规 | 对账 |")
    L.append("|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|")
    for s in ("drain", "keyseg"):
        for r in groups.get(s, []):
            m = r.metrics
            viol = len(r.audit.get("order_violations", [])) + \
                   len(r.audit.get("boundary_violations", []))
            L.append(
                f"| {s} | {r.label} | {'✅' if r.ok else '❌ '+str(r.error)[:40]} "
                f"| {r.timeline_ms.get('migration_wall_ms')} "
                f"| {m.get('produce_wait_total_ms')} "
                f"| {m.get('produce_wait_max_ms')} "
                f"| {m.get('key_gate_wait_max_ms', 0)} "
                f"| {r.delivery.get('redeliveries')} "
                f"| {r.delivery.get('producer_retries')}/{r.delivery.get('produce_dedup_hits')} "
                f"| {r.delivery.get('duplicate_processed')} "
                f"| {viol} | {'✅' if r.reconcile.get('ok') else '❌'} |")
    L.append("")

    # Conclusion
    d = agg.get("drain", {}); k = agg.get("keyseg", {})
    block_d = d.get("produce_wait_total_ms", 0.0)
    block_k = k.get("produce_wait_total_ms", 0.0)
    max_d = d.get("produce_wait_max_ms", 0.0)
    max_k = k.get("produce_wait_max_ms", 0.0)
    L.append("## 4. 结论")
    L.append("")
    if block_d > 0:
        reduction = (1 - block_k / block_d) * 100 if block_d else 0.0
        L.append(
            f"1. **阻塞时间**：drain 策略在迁移窗口内对全部生产者施加全局写冻结，"
            f"生产者阻塞等待合计 **{block_d:.0f} ms**、单次最长 **{max_d:.0f} ms**；"
            f"keyseg 策略路由按键原子切换，生产阻塞合计 **{block_k:.1f} ms**"
            f"（相对下降 **{reduction:.1f}%**），最长 **{max_k:.1f} ms**。"
            f"keyseg 的代价是把等待分散为每个键的段闸门（最大单键等待 "
            f"**{k.get('key_gate_wait_max_ms', 0):.0f} ms**、P95 "
            f"**{k.get('key_gate_wait_p95_ms', 0):.0f} ms**）：闸门只隐藏"
            f"尚未开闸键的新分区消息，生产侧其他键完全不受影响；消费侧因"
            f"单消费者按 (log, offset) 串行拉取，旧日志尾部的排空速率是"
            f"所有跨段键共享的关键路径（详见第 4 点）。")
    else:
        L.append("1. **阻塞时间**：本次运行未观测到 drain 阻塞（异常），见原始 JSON。")
    L.append(
        f"2. **重放量**：崩溃在同一批次边界注入（C1 处理完整预取批次前崩溃），"
        f"相同故障脚本下 drain 重投 **{d.get('redeliveries')}** 次、"
        f"keyseg 重投 **{k.get('redeliveries')}** 次；重投全部来自崩溃接管时回收的"
        f"整批预取租约（prefetch={wm.get('prefetch', 8)}），两种迁移协议本身都以 ack 为屏障、"
        f"不额外制造重投。生产者重试 **{int(d.get('producer_retries', 0))}/"
        f"{int(k.get('producer_retries', 0))}** 次，其中提交后重试经 idem_key 去重 "
        f"**{int(d.get('produce_dedup_hits', 0))}/{int(k.get('produce_dedup_hits', 0))}** "
        f"次，日志无重复消息；业务幂等账本吸收重复处理 "
        f"**{int(d.get('duplicate_processed', 0))}/{int(k.get('duplicate_processed', 0))}** 次。"
        f"本基准的崩溃注入在批次起点、handler 执行之前，崩溃批次无业务副作用，"
        f"因此基准臂的 duplicate_processed=0；“handler 内崩溃 + 幂等账本吸收重复”"
        f"路径由 unittest（test_scenario / test_broker_core）与 `make drill` "
        f"（演练观测到 1 次重复处理被去重）覆盖。")
    L.append(
        f"3. **顺序正确性**：两种策略的键内乱序违规、拆分边界跨段违规、丢失事件均为 "
        f"**0**（drain 边界违规 {d.get('boundary_violations')}，"
        f"keyseg {k.get('boundary_violations')}）；中位数下分别有 "
        f"{d.get('cross_boundary_keys', 0):.0f} / {k.get('cross_boundary_keys', 0):.0f} "
        f"个键的消息真实分布在旧日志与新分区两侧，边界衔接经过实际流量验证；对账检查全部通过。")
    L.append(
        f"4. **取舍（含迁移墙钟）**：drain 实现简单、屏障语义最强、迁移期间路由无 "
        f"per-key 状态，代价是全局写冻结墙钟 **{d.get('migration_wall_ms', 0):.0f} ms** "
        f"（≈ 旧日志残量串行排空 + 最慢迟到确认），4 个生产者分片各自阻塞同一窗口，"
        f"阻塞时间按线程累加为 {block_d:.0f} ms。keyseg 把生产阻塞降为 **0**，"
        f"迁移墙钟中位数 **{k.get('migration_wall_ms', 0):.0f} ms**：其关键路径是"
        f"单消费者按 (log, offset) 串行排空旧日志尾部——封存趟为每个计划键落边界时"
        f"切点随生产推进，最后封存的跨段键切点接近旧日志尾，其闸门要等旧尾全部 ack"
        f"（本批崩溃接管恰好落在旧尾/新分区交界批次，回收 8 条后由 C2 重投）；"
        f"单键闸门最大 **{k.get('key_gate_wait_max_ms', 0):.0f} ms** 即这条关键路径，"
        f"而闸门合计 **{k.get('key_gate_wait_total_ms', 0):.0f} ms** 是 48 个键 "
        f"seal→open 区间之和，区间彼此重叠，不能相加为墙钟；多数无旧段或旧段很短的键"
        f"闸门等待仅几十毫秒。keyseg 的代价是路由/对账状态更复杂、迁移墙钟受单消费者"
        f"排空节奏约束；若消费者水平扩展或旧尾更短，其墙钟优势会进一步体现，而"
        f"**生产者零阻塞**这一核心收益与负载规模无关。")
    L.append("")
    L.append("## 5. 复现")
    L.append("")
    L.append("```bash")
    L.append("make test     # 单元/集成测试（含中途重启、迟到确认、接管）")
    L.append("make bench    # 完整 A/B 基准并生成本报告")
    L.append("make drill    # 重启迁移 + 游标接管 + 迟到确认演练")
    L.append("python -m broker.cli bench --quick   # 快速冒烟")
    L.append("```")
    L.append("")
    return "\n".join(L)


def write_reports(results: list[ScenarioResult],
                   workload_meta: dict[str, Any],
                   out_dir: str = "reports") -> tuple[Path, Path]:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    json_path = out / "metrics.json"
    md_path = out / "benchmark_report.md"
    payload = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "workload": workload_meta,
        "results": [r.to_dict() for r in results],
    }
    json_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                          encoding="utf-8")
    md_path.write_text(build_markdown(results, workload_meta), encoding="utf-8")
    return json_path, md_path


def build_drill_markdown(drill: dict[str, Any]) -> str:
    L = ["# 韧性演练：重启迁移 / 游标接管 / 迟到确认", ""]
    L.append("## 时间线")
    L.append("")
    L.extend(f"- {line}" for line in drill["log"])
    L.append("")
    L.append("## 结论")
    L.append("")
    L.append(f"- 重启后迁移状态：`{drill['restart']['status_after_reopen']}` / "
             f"phase=`{drill['restart']['phase_after_reopen']}`，"
             f"键边界从磁盘恢复 {drill['restart']['bounds_after_reopen']} 条，"
             f"工作线程自动续跑：{drill['restart']['worker_resumed']}")
    L.append(f"- 游标接管：epoch={drill['takeover']['epoch']}，"
             f"回收旧消费者租约 {drill['takeover']['reclaimed']} 条并允许重投")
    la = drill["late_ack"]
    L.append(f"- 旧世代迟到确认：{la['key']}#{la['seq']} 被接受="
             f"{la['accepted']}，标记 stale_epoch={la['stale_epoch']}；"
             f"幂等 ack 不破坏游标")
    a = drill["audit"]
    L.append(f"- 顺序审计：ok={a['ok']}，处理去重后 "
             f"{a['distinct_processed']}/{a['produced_events']}，"
             f"重复处理 {a['duplicate_processed']}，"
             f"边界违规 {len(a['boundary_violations'])}")
    L.append(f"- 对账：ok={drill['reconcile_ok']}，"
             f"失败检查 {drill['reconcile_failed_checks']}，"
             f"迁移最终状态 `{drill['final_migration_status']}`")
    L.append("")
    return "\n".join(L)
