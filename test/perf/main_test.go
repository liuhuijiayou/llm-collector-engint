// Package perf_test 的 TestMain 在测试入口把 slog 默认级别提升到 Error，
// 抑制 Service.Handle 在 benchmark 中输出的 INFO/WARN 级别日志（如
// 「use unspecified schedule role」「kv msg sample」），避免它们与
// benchmark 结果行交错，使 benchstat 能正确解析输出。
//
// 该设置只影响日志级别，不改变任何业务语义或 benchmark Payload。
package perf_test

import (
	"log/slog"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	level := slog.LevelError
	if os.Getenv("LUCARIO_DEBUG_LOGS") != "" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
	os.Exit(m.Run())
}
