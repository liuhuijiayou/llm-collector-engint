#!/usr/bin/env python3
"""kvevent-sim-report.py — 汇总 kvevent-sim 的 JSON 报告与 pprof top，输出可信结论。

用法：
    python3 script/kvevent-sim-report.py <sim-out-dir>

目录约定（由 script/kvevent-sim-run.sh 生成）：
    report.json          必需，SimReport JSON
    cpu.top.txt          可选，`go tool pprof -top` 输出
    heap_alloc.top.txt   可选（-sample_index=alloc_space）
    heap_inuse.top.txt   可选
    mutex.top.txt        可选
    block.top.txt        可选

仅依赖 Python 标准库。

统计口径（与旧版关键差异）：
  - 正式吞吐使用 completed_in_window / Duration，不再使用 drain 后 handled/elapsed；
    delivery=100% 仅表示 drain 期排空了已接受消息，不能直接推导「吞吐达标」。
  - sustainable=true 同时要求：generated ≈ planned、driver_dropped==0、窗口内
    完成速率达到目标、窗口结束时无大量 backlog、一致性通过、drain 未超时。
  - 不根据 CPU/Heap Profile 自动断言 GC/DecodeBatch/Cache 是瓶颈，只展示观测数据。
"""

import json
import os
import re
import sys

# ── pprof top 解析 ────────────────────────────────────────────────────────────

# `go tool pprof -top` 行格式：
#   .flat  flat%   sum%    cum   cum%   name
# 数值带单位（ms/s/%/ns...），如 "1.02s 12.34% 56.78% 2.00s 23.45% pkg.Func"
TOP_LINE = re.compile(
    r"^\s*([\d.]+)(ns|us|ms|s|TB|GB|MB|kB|B|%)?\s+([\d.]+)%\s+([\d.]+)%\s+"
    r"([\d.]+)(ns|us|ms|s|TB|GB|MB|kB|B|%)?\s+([\d.]+)%\s+(\S.*)$"
)


def parse_top(path, limit=15):
    """返回 [(flat_percent, cum_percent, func_name), ...]，按 flat% 降序。"""
    rows = []
    try:
        with open(path, "r", errors="replace") as f:
            for line in f:
                m = TOP_LINE.match(line)
                if not m:
                    continue
                flat_pct = float(m.group(3))
                cum_pct = float(m.group(7))
                name = m.group(8).strip()
                rows.append((flat_pct, cum_pct, name))
    except FileNotFoundError:
        return None
    rows.sort(key=lambda r: r[0], reverse=True)
    return rows[:limit]


# ── 函数归属分桶 ──────────────────────────────────────────────────────────────

BUCKETS = [
    ("msgpack 信封解码(prepare)", ["DecodeMessage", "NormalizeTypedKVIdentity",
                            "msgpack", "(*Consumer).prepare", "consumer.prepare"]),
    ("kvevent.DecodeBatch", ["kvevent.DecodeBatch", "kvevent.decode"]),
    ("kvcache 校验/写入", ["kvcache", "applyBatch", "validateBatch", "applyStore",
                     "applyRemove", "clonePrefixes", "touchedHashes"]),
    ("cursor 提交", ["cursor."]),
    ("actor/mailbox", ["chansend", "chanrecv", "instanceActor", "Submit",
                  "selectgo", "gopark"]),
    ("锁竞争", ["sync.(*Mutex)", "sync.(*RWMutex)", "runtime.lock", "lock2",
           "sync.(*WaitGroup)", "sync.(*Map)"]),
    ("GC/分配", ["mallocgc", "gcBgMarkWorker", "scanobject", "runtime.gc",
             "memmove", "memclrNoHeapPointers", "growslice", "newobject"]),
    ("调度/系统", ["runtime.schedule", "findRunnable", "syscall", "runtime.gosched",
              "netpoll", "time.Now", "nanotime"]),
]


def bucketize(rows):
    """把 top 行按 BUCKETS 归并，返回 (buckets, other)。buckets: [(名, flat%汇总, top函数)]"""
    out = {name: [0.0, []] for name, _ in BUCKETS}
    other = 0.0
    for flat, cum, fn in rows or []:
        for name, keys in BUCKETS:
            if any(k in fn for k in keys):
                out[name][0] += flat
                out[name][1].append((flat, fn))
                break
        else:
            other += flat
    res = []
    for name, (pct, fns) in out.items():
        fns.sort(key=lambda x: x[0], reverse=True)
        res.append((name, pct, fns[:2]))
    res.sort(key=lambda x: x[1], reverse=True)
    return res, other


# ── 报告读取 ──────────────────────────────────────────────────────────────────


def load_report(d):
    with open(os.path.join(d, "report.json")) as f:
        return json.load(f)


def fmt_us(us):
    if us >= 1000:
        return f"{us/1000:.2f}ms"
    return f"{us}us"


def latency_row(name, lat):
    return (f"  {name:<14} n={lat['count']:<8} "
            f"P50={fmt_us(lat['p50_us']):<9} P95={fmt_us(lat['p95_us']):<9} "
            f"P99={fmt_us(lat['p99_us']):<9} Max={fmt_us(lat['max_us'])}")


def main():
    d = sys.argv[1] if len(sys.argv) > 1 else "."
    r = load_report(d)
    cfg = r["config"]
    rt = r["runtime"]

    duration_sec = r.get("duration_sec", cfg["Duration"] / 1e9)
    if duration_sec <= 0:
        duration_sec = 1e-9

    # ── 目标负载 ─────────────────────────────────────────────────────────────
    target_msg_per_sec = cfg["Instances"] * cfg["MsgPerSec"]
    target_total = target_msg_per_sec * duration_sec

    print("=" * 72)
    print("KV Event 仿真压测报告")
    print("=" * 72)
    print(f"场景: {cfg['Instances']} instances × {cfg['MsgPerSec']} msg/s × "
          f"{cfg['HashesPerMsg']} hashes/msg "
          f"({cfg['EventsPerMsg']} events × {cfg['HashesPerEvnt']} hashes)")
    print(f"时长: elapsed={r['elapsed_sec']:.1f}s "
          f"(duration={duration_sec:.0f}s warmup={cfg['Warmup']/1e9:.1f}s) "
          f"seed={cfg['Seed']}")
    print(f"目标: {target_msg_per_sec:.0f} msg/s × {duration_sec:.0f}s = "
          f"{target_total:.0f} msg (measurement 窗口)")
    mix = (f"add={cfg['AddRatio']} remove={cfg['RemoveRatio']} clear={cfg['ClearRatio']} "
           f"target_resident={cfg['TargetResident']} dp_rank={cfg['DPRank']}")
    print(f"混合: {mix}")
    inj = (f"dup={cfg['DuplicateRatio']} gap={cfg['GapRatio']} reorder={cfg['ReorderRatio']} "
           f"hot={cfg['HotInstances']}x{cfg['HotFactor']} burst={cfg['BurstRatio']}/{cfg['BurstSize']} "
           f"jitter={cfg['JitterRatio']}")
    print(f"注入: {inj}")
    gen_workers = cfg.get("GeneratorWorkers", 0)
    print(f"造流: generator_workers={gen_workers} dispatcher_shards=64×1024")
    print()

    # ── measurement 口径计数 ──────────────────────────────────────────────────
    planned = r.get("planned_measurement", 0)
    generated = r.get("generated_measurement", 0)
    submitted = r.get("submitted_measurement", 0)
    completed_in_window = r.get("completed_in_window", 0)
    completed_during_drain = r.get("completed_during_drain", 0)
    driver_dropped = r.get("driver_dropped", 0)
    backlog = r.get("backlog_at_measurement_end", 0)
    drain_sec = r.get("drain_duration_sec", 0.0)

    actual_gen_per_sec = generated / duration_sec
    actual_completed_per_sec = completed_in_window / duration_sec

    print("measurement 计数:")
    print(f"  planned      = {planned}")
    print(f"  generated    = {generated}  ({generated - submitted - driver_dropped} = "
          f"submitted {submitted} + driver_dropped {driver_dropped})")
    print(f"  submitted    = {submitted}")
    print(f"  completed    = {completed_in_window} (in-window) + "
          f"{completed_during_drain} (during-drain) = {completed_in_window + completed_during_drain}")
    print(f"  driver_dropped = {driver_dropped}")
    print(f"  backlog_at_end = {backlog}")
    print()

    print("吞吐 (measurement-only, 基于 Duration):")
    print(f"  目标 msg/s          = {target_msg_per_sec:.0f}")
    print(f"  实际生成 msg/s      = {actual_gen_per_sec:.0f}  "
          f"({generated}/{duration_sec:.0f}s)")
    print(f"  实际窗口完成 msg/s  = {actual_completed_per_sec:.0f}  "
          f"({completed_in_window}/{duration_sec:.0f}s)  ← 正式容量吞吐")
    print(f"  hash ops/s          = {r['hash_ops_per_s']:.0f}")
    delivery = (completed_in_window + completed_during_drain) / generated if generated else 0
    print(f"  delivery ratio      = {delivery:.4f}  (drain 期排空比例，"
          f"不能直接推导吞吐达标)")
    print()

    print("延迟:")
    print(latency_row("mailbox_recv", r["mailbox_recv_latency"]))
    print(latency_row("queue_time", r["queue_time"]))
    print(latency_row("write_done", r["write_done_latency"]))
    if "encode_latency" in r:
        print(latency_row("encode_latency", r["encode_latency"]))
    if "schedule_lag" in r:
        print(latency_row("schedule_lag", r["schedule_lag"]))
    print()

    print("处置与背压:")
    print(f"  ack={r['ack']} drop={r['drop']} retry={r['retry']} "
          f"submit_errors={r['submit_errors']} mailbox_full={r['mailbox_full']} "
          f"driver_dropped={driver_dropped}")
    print(f"  drain: completed_during_drain={completed_during_drain} "
          f"drain_duration={drain_sec:.2f}s")
    print()

    print("运行时:")
    print(f"  goroutines_max={rt['goroutines_max']} "
          f"heap_alloc_max={rt['heap_alloc_max_bytes']/2**20:.0f}MiB "
          f"heap_sys_max={rt['heap_sys_max_bytes']/2**20:.0f}MiB")
    print(f"  num_gc={rt['num_gc']} gc_pause_total={rt['gc_pause_total_ns']/1e6:.1f}ms "
          f"alloc_rate={rt['alloc_rate_mb_per_s']:.0f}MB/s")
    print()

    cons = r["consistency"]
    print(f"一致性: checked={cons['checked_instances']} "
          f"mismatches={cons['mismatches']} ok={cons['ok']}")
    print()

    # ── pprof 分桶（仅展示，不断言瓶颈）──────────────────────────────────────
    profiles = {
        "CPU": "cpu.top.txt",
        "Heap(alloc_space)": "heap_alloc.top.txt",
        "Heap(inuse)": "heap_inuse.top.txt",
        "Mutex": "mutex.top.txt",
        "Block": "block.top.txt",
    }
    parsed = {}
    for label, fname in profiles.items():
        rows = parse_top(os.path.join(d, fname))
        if rows:
            parsed[label] = rows
            print(f"{label} top 分桶:")
            buckets, other = bucketize(rows)
            for name, pct, fns in buckets:
                if pct < 0.5:
                    continue
                detail = "; ".join(f"{fn}({p:.1f}%)" for p, fn in fns)
                print(f"  {name:<24} {pct:5.1f}%  {detail}")
            if other >= 1:
                print(f"  {'其他':<24} {other:5.1f}%")
            print(f"  ─ top 函数: " + "; ".join(f"{fn} {p:.1f}%" for p, _, fn in rows[:5]))
            print()

    # ── 结论（基于 valid/sustainable + 门槛，不根据 profile 断言）─────────────
    print("=" * 72)
    print("结论")
    print("=" * 72)

    threshold = r.get("sustainable_threshold", 0.99)
    print(f"sustainable 门槛（固定）: generated >= {threshold*100:.0f}% of planned, "
          f"completed_in_window >= {threshold*100:.0f}% of target, "
          f"backlog <= {(1-threshold)*100:.0f}% of target")

    valid = r.get("valid", False)
    sustainable = r.get("sustainable", False)

    # 判断 driver 是否达到计划造流速率
    driver_ok = planned > 0 and generated >= planned * threshold
    driver_dropped_ok = driver_dropped == 0
    drain_ok = not r.get("drain_timed_out", False) and drain_sec > 0
    # drain_timed_out 没有单独字段；用 valid 与 driver/backlog 的组合推断
    cons_ok = cons["ok"]

    if not driver_ok or not driver_dropped_ok:
        print()
        print("压测无效：driver 未达到目标造流速率，不能判断业务链路容量。")
        reasons = []
        if not driver_ok:
            reasons.append(f"generated={generated} < {threshold*100:.0f}% of planned={planned}")
        if not driver_dropped_ok:
            reasons.append(f"driver_dropped={driver_dropped} > 0 (dispatcher 队列溢出)")
        if not drain_ok:
            reasons.append("drain 超时或未完成")
        if not cons_ok:
            reasons.append(f"一致性校验失败 mismatches={cons['mismatches']}")
        for x in reasons:
            print(f"  - {x}")
        print()
        print("提示: 排查 generator worker 数量、dispatcher 分片队列容量、"
              "encode 速度（schedule_lag 应接近 0）；"
              "driver 不达标时不要据此推断业务链路容量。")
        return

    if not valid:
        print()
        print("压测无效：结果不可信。")
        reasons = []
        if not drain_ok:
            reasons.append("drain 超时或未完成")
        if not cons_ok:
            reasons.append(f"一致性校验失败 mismatches={cons['mismatches']}")
        for x in reasons:
            print(f"  - {x}")
        return

    # driver 达标且 valid，判断业务链路容量
    completion_ratio = completed_in_window / target_total if target_total > 0 else 0
    backlog_ratio = backlog / target_total if target_total > 0 else 0

    if sustainable:
        print()
        print(f"吞吐达标: 窗口内完成 {completed_in_window} msg "
              f"({actual_completed_per_sec:.0f} msg/s) >= "
              f"{threshold*100:.0f}% 目标 {target_total:.0f} msg；"
              f"backlog={backlog} ({backlog_ratio*100:.2f}% of target)；"
              f"drain 在 {drain_sec:.2f}s 内排空 {completed_during_drain} msg；"
              f"一致性通过。")
    else:
        print()
        print("容量未达标：业务处理速度低于目标负载，measurement 结束时存在积压。")
        reasons = []
        if completion_ratio < threshold:
            reasons.append(
                f"completed_in_window={completed_in_window} "
                f"({completion_ratio*100:.1f}% of target {target_total:.0f}) < "
                f"{threshold*100:.0f}%"
            )
        if backlog_ratio > (1 - threshold):
            reasons.append(
                f"backlog={backlog} ({backlog_ratio*100:.2f}% of target) > "
                f"{(1-threshold)*100:.0f}% 容差"
            )
        for x in reasons:
            print(f"  - {x}")
        print()
        print("提示: 提高业务处理速度（DecodeBatch/Cache apply/Cursor commit）或"
              "降低目标负载；delivery=100% 仅表示 drain 期排空，不代表窗口内达标。")

    print()
    print("观测数据（不断言瓶颈）:")
    print(f"  schedule_lag P99 = {fmt_us(r.get('schedule_lag', {}).get('p99_us', 0))}  "
          f"(持续增长说明 generator 跟不上计划速率)")
    print(f"  encode_latency P99 = {fmt_us(r.get('encode_latency', {}).get('p99_us', 0))}  "
          f"(造流编码开销，不计入业务热路径)")
    print(f"  write_done P99 = {fmt_us(r['write_done_latency']['p99_us'])}  "
          f"(actor 处理 → apply+cursor 完成)")
    print(f"  queue_time P99 = {fmt_us(r['queue_time']['p99_us'])}  "
          f"(actor mailbox 排队)")
    print(f"  mailbox_recv P99 = {fmt_us(r['mailbox_recv_latency']['p99_us'])}  "
          f"(信封解码 + identity 规范化)")
    print(f"  alloc_rate = {rt['alloc_rate_mb_per_s']:.0f}MB/s, "
          f"num_gc={rt['num_gc']}, "
          f"gc_pause_total={rt['gc_pause_total_ns']/1e6:.1f}ms")
    print()
    print("注: 不根据 CPU/Heap Profile 自动断言 GC/DecodeBatch/Cache 是瓶颈；"
          "如启用 Profile，请人工对照上方分桶数据定位。")


if __name__ == "__main__":
    main()
