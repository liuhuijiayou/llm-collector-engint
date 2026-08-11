#!/usr/bin/env bash
# kvevent-sim-run.sh — KV Event 线上流量仿真压测一键运行脚本（在压测机上执行）。
#
# 默认场景：2000 instances × 1 msg/s × 4000 hashes/msg，5min 测量 + 30s 预热，
# 不采集任何 pprof（capacity 模式）；结束后用 script/kvevent-sim-report.py 生成
# 可信结论（仅需 python3 标准库）。
#
# 用法：
#   script/kvevent-sim-run.sh                      # 默认 2000x1x4000 场景，无 profile
#   script/kvevent-sim-run.sh -instances 4000 -qps 2   # 追加/覆盖任意 kvevent-sim 参数
#
# 环境变量：
#   SIM_OUT_DIR   输出目录（默认 sim-out/<时间戳>）
#   SIM_DURATION  测量时长（默认 5m）
#   SIM_WARMUP    预热时长（默认 30s）
#   SIM_SEED      随机种子（默认 42）
#   SIM_PROFILE   采集哪种 profile：none(默认) | cpu | heap | mutex | block
#                 正式 capacity 测试默认 none；同一次运行最多启用一种 profile。
#   SIM_SKIP_ANALYZE=1  只跑压测，不生成 top/结论
set -euo pipefail

cd "$(dirname "$0")/.."

SIM_OUT_DIR=${SIM_OUT_DIR:-sim-out/$(date +%Y%m%d-%H%M%S)}
SIM_DURATION=${SIM_DURATION:-5m}
SIM_WARMUP=${SIM_WARMUP:-30s}
SIM_SEED=${SIM_SEED:-42}
SIM_PROFILE=${SIM_PROFILE:-none}
mkdir -p "${SIM_OUT_DIR}"

BIN="${SIM_OUT_DIR}/lucario"
echo "==> building ${BIN}"
go build -o "${BIN}" ./cmd/lucario

# ── 构造 profile 参数：同一次运行最多启用一种 profile ──────────────────────
PROFILE_ARGS=()
case "${SIM_PROFILE}" in
  none)
    # capacity 模式默认不采集任何 profile，避免 profile 采样开销干扰吞吐测量
    ;;
  cpu)
    PROFILE_ARGS+=("-cpuprofile" "${SIM_OUT_DIR}/cpu.pprof")
    ;;
  heap)
    PROFILE_ARGS+=("-heapprofile" "${SIM_OUT_DIR}/heap.pprof")
    ;;
  mutex)
    PROFILE_ARGS+=("-mutexprofile" "${SIM_OUT_DIR}/mutex.pprof")
    ;;
  block)
    PROFILE_ARGS+=("-blockprofile" "${SIM_OUT_DIR}/block.pprof")
    ;;
  *)
    echo "!! SIM_PROFILE=${SIM_PROFILE} 不支持，可选: none|cpu|heap|mutex|block" >&2
    exit 2
    ;;
esac

echo "==> running kvevent-sim (SIM_PROFILE=${SIM_PROFILE}, artifacts in ${SIM_OUT_DIR})"
set +e
"${BIN}" kvevent-sim \
  -instances 2000 -qps 1 -hashes-per-msg 4000 \
  -duration "${SIM_DURATION}" -warmup "${SIM_WARMUP}" -seed "${SIM_SEED}" \
  ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"} \
  -o "${SIM_OUT_DIR}/report.json" \
  "$@" \
  2> "${SIM_OUT_DIR}/stderr.log"
rc=$?
set -e
if [ ${rc} -ne 0 ]; then
  echo "!! kvevent-sim exited with ${rc}; last stderr lines:"
  tail -20 "${SIM_OUT_DIR}/stderr.log" || true
  exit ${rc}
fi

if [ "${SIM_SKIP_ANALYZE:-0}" = "1" ]; then
  echo "==> done (analysis skipped). artifacts: ${SIM_OUT_DIR}"
  exit 0
fi

# ── 仅对启用的 profile 生成 pprof top（避免在未采集时产生空文件）────────────
echo "==> generating pprof tops (SIM_PROFILE=${SIM_PROFILE})"
if [ "${SIM_PROFILE}" = "cpu" ]; then
  go tool pprof -top -nodecount=30 "${BIN}" "${SIM_OUT_DIR}/cpu.pprof" \
    > "${SIM_OUT_DIR}/cpu.top.txt" 2>/dev/null || true
fi
if [ "${SIM_PROFILE}" = "heap" ]; then
  # heap 同时采 alloc_space（分配压力）与 inuse_space（驻留）两个视角。
  # 注意：in-use heap 仅在运行结束时采一次（runtime.GC() 后），不反映峰值驻留，
  # 报告中标记为「运行结束 GC 后的 in-use 快照」，不代表峰值。
  go tool pprof -top -nodecount=30 -sample_index=alloc_space "${BIN}" "${SIM_OUT_DIR}/heap.pprof" \
    > "${SIM_OUT_DIR}/heap_alloc.top.txt" 2>/dev/null || true
  go tool pprof -top -nodecount=30 "${BIN}" "${SIM_OUT_DIR}/heap.pprof" \
    > "${SIM_OUT_DIR}/heap_inuse.top.txt" 2>/dev/null || true
fi
if [ "${SIM_PROFILE}" = "mutex" ]; then
  go tool pprof -top -nodecount=30 "${BIN}" "${SIM_OUT_DIR}/mutex.pprof" \
    > "${SIM_OUT_DIR}/mutex.top.txt" 2>/dev/null || true
fi
if [ "${SIM_PROFILE}" = "block" ]; then
  go tool pprof -top -nodecount=30 "${BIN}" "${SIM_OUT_DIR}/block.pprof" \
    > "${SIM_OUT_DIR}/block.top.txt" 2>/dev/null || true
fi

echo "==> analyzing"
python3 script/kvevent-sim-report.py "${SIM_OUT_DIR}" | tee "${SIM_OUT_DIR}/conclusion.txt"

echo "==> done. artifacts: ${SIM_OUT_DIR}"
