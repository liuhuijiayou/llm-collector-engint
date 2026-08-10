// Package perf 提供 perflog 指标上报入口，指标与 tag 常量集中在 metrics.go。
package perf

import (
	"time"

	"git.corp.kuaishou.com/infra/infra-framework-go.git/perflog"
)

const (
	// namespaceProd 是生产环境上报的 namespace，对应 grafana 线上数据源。
	namespaceProd = "public.cloud.lucario"
	// namespaceTest 是测试环境上报的 namespace，用于隔离压测/灰度产生的脏数据。
	namespaceTest = "public.cloud.lucario.test"
)

const bizDef = "public"

// namespace 默认走生产。由 SetTestNamespace 在进程启动早期（config.Load 之后、
// 任何子组件构造前）切换；此后所有 Record 只读，不再并发写，故无需加锁。
var namespace = namespaceProd

// SetTestNamespace 切换 perf 指标上报的 namespace。useTest=true 时切到
// namespaceTest，否则切回 namespaceProd。必须在任何 Record 调用前调用一次。
func SetTestNamespace(useTest bool) {
	if useTest {
		namespace = namespaceTest
	} else {
		namespace = namespaceProd
	}
}

// Tag 是单条指标的一个维度键值对。
type Tag struct {
	Key   string
	Value string
}

// Record 上报一条指标，tags 最多取前 6 个（perflog.Log6 上限）。
func Record(metric string, value int, tags ...Tag) {
	tag := func(i int) string {
		if i >= len(tags) {
			return ""
		}
		return tags[i].Key + "=" + tags[i].Value
	}
	perflog.Log6(bizDef, namespace, metric, tag(0), tag(1), tag(2), tag(3), tag(4), tag(5), uint64(value))
}

// RecordCostUS records elapsed time and preserves an in-flight panic.
func RecordCostUS(metric string, start time.Time, tags func(bool) []Tag) {
	recovered := recover()
	Record(metric, int(time.Since(start).Microseconds()), tags(recovered != nil)...)
	if recovered != nil {
		panic(recovered)
	}
}
