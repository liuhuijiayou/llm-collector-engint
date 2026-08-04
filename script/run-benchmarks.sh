#!/bin/sh

set -eu

LUCARIO_BENCH_TIME=${LUCARIO_BENCH_TIME:-300ms}
LUCARIO_BENCH_COUNT=${LUCARIO_BENCH_COUNT:-5}

go test \
  ./pkg/kvevent \
  ./pkg/kvcache \
  ./pkg/kvsink \
  ./pkg/kvrecover \
  ./test/perf \
  -run '^$' \
  -bench . \
  -benchmem \
  -benchtime="${LUCARIO_BENCH_TIME}" \
  -count="${LUCARIO_BENCH_COUNT}"
