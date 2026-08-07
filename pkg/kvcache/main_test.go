package kvcache

import (
	"log/slog"
	"os"
	"testing"
)

// TestMain 在测试入口统一配置 slog 级别，使 kvcache 路径里的 slog.Debug
// 测试日志（如 decodeHandleContext 输出的 msg 里 KV Event 数量、Handle
// 输出的游标决策等）可以通过环境变量 LUCARIO_DEBUG_LOGS=1 在 go test
// 时被看到。
//
// 默认仍为 Info 级别，避免大量 Debug 日志干扰普通测试输出；benchmark 与
// query 测试也不受影响。仅当显式设置 LUCARIO_DEBUG_LOGS 时才提升到 Debug：
//
//	LUCARIO_DEBUG_LOGS=1 go test -v ./pkg/kvcache/...
//	LUCARIO_DEBUG_LOGS=1 go test -v ./pkg/consumer/...
//
// 注意：Go 每个包只能有一个 TestMain，因此 kvcache 与 consumer 各自维护一份。
func TestMain(m *testing.M) {
	configureTestLogger()
	os.Exit(m.Run())
}

func configureTestLogger() {
	level := slog.LevelInfo
	if os.Getenv("LUCARIO_DEBUG_LOGS") != "" {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))
}
