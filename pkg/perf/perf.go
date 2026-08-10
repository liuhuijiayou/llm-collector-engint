// Package perf 提供 perflog 指标上报入口，指标与 tag 常量集中在 metrics.go。
package perf

import (
	"git.corp.kuaishou.com/infra/infra-framework-go.git/perflog"
)

const namespace = "public.cloud.lucario"
const BizDef = "public"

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
	perflog.Log6(BizDef, namespace, metric, tag(0), tag(1), tag(2), tag(3), tag(4), tag(5), uint64(value))
}
