// Package kvsink implements Layer E: it persists Layer D 的内存账本变更到 Redis，
// 作为本项目重启时快速恢复内存的 snapshot。
//
// 定位（与 docs/layer-e-redis-sink.md 一致）：
//   - Redis 的唯一读者是本项目自身的 Layer F 恢复流程；
//   - Redis 不是 SoT，Kafka 才是；
//   - Redis 不服务在线查询，MatchPrefix 只走内存。
//
// 与设计文档的两处关键差异（见讨论决策 D2 / D3）：
//
//  1. 使用原生 Hash 而非 RedisJSON。kedis 未封装任何 JSON.* 命令，
//     且本地无 RedisJSON 环境可供单测；Placements 本身就是扁平映射，
//     天然契合 Hash。
//
//  2. Flush 是同步的。因为 fwkafka 不暴露 seek，Kafka offset 一旦推进就无法
//     回退，所以必须先把数据钉在 Redis 里，再让调用方返回 Ack。
package kvsink

import (
	"time"

	"github.com/go-redis/redis/v7"
)

// Commands 是 Layer E 需要的最小 Redis 能力集。
//
// 刻意不直接依赖 pkg/redis：后者传递引入 kedis → internal/kess，而 kess 的
// init() 在缺少 kess-agent 配置时会直接 Fatalf，导致本包无法在本地单测。
// 由 cmd/lucario 负责把 *kedis.Kedis 注入进来（其方法签名与本接口一致）。
type Commands interface {
	// Pipeline 批量发送单个 delta 的业务命令。这里刻意不使用 TxPipeline：
	// 生产 Redis 经 Proxy 分片，在未确认跨分片 MULTI/EXEC 语义前不能依赖它
	// 提供原子性。所有入队命令都必须是可安全重试的幂等写。
	Pipeline() redis.Pipeliner
	// Set 在所有业务命令和清理命令确认成功后单独推进持久化 cursor。
	// 将它从 Pipeline 拆出，避免某条业务命令失败时后续 cursor 仍被执行。
	Set(key string, value interface{}, expiration time.Duration) *redis.StatusCmd
	// ZAdd 刷新 cursor worker 的过期时间；ZRemRangeByScore 回收过期注册项。
	ZAdd(key string, members ...*redis.Z) *redis.IntCmd
	ZRemRangeByScore(key, min, max string) *redis.IntCmd
	// HLen 用于判断节点在删除 placement 后是否只剩元数据字段。
	HLen(key string) *redis.IntCmd
	// Del 回收已无任何 placement 的节点。
	Del(keys ...string) *redis.IntCmd
	// SCard 采样反向索引大小，用于 Big Set 观测。
	SCard(key string) *redis.IntCmd
	// Get 读取 leader epoch，用于裂脑观测（首版不做 fencing）。
	Get(key string) *redis.StringCmd
}
