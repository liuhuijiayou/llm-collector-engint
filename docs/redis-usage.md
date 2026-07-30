# 快手内部 Redis 接入指南（基于 meta-manager 项目实践）

> 本文档基于 `meta-manager` 项目中已有的 Redis 使用方式整理，供其他项目在快手内部接入 Redis 时参考。

## 1. 背景与核心组件

快手内部并不直接使用 Redis 的原生 host/port 连接方式，而是通过公司自研的 **kedis** SDK 接入，底层仍然使用社区标准的 `go-redis/redis` v7 客户端。

- **kedis 包路径**：`git.corp.kuaishou.com/infra/infra-framework-go.git/kedis`
- **底层客户端**：`github.com/go-redis/redis/v7`
- **资源发现**：kedis 依赖 KCC（Kuaishou Config Center）+ kess 环境，通过 **KCC 资源名** 而非 IP/端口来连接 Redis，具备容错与负载均衡能力
- **限制**：kedis 只支持资源注册在 kconf 平台（不支持 zookeeper），且运行环境必须能访问 kess

## 2. 依赖引入

`go.mod`（或 vendor）中需要包含：

```go
require (
    git.corp.kuaishou.com/infra/infra-framework-go.git v...  // 提供 kedis 子包
    github.com/go-redis/redis/v7 v7.x.x
)
```

## 3. 客户端封装

meta-manager 对 kedis 做了一层薄封装（`pkg/client/redis.go`），核心代码如下：

```go
package client

import (
    "fmt"
    "log"
    "time"

    "github.com/go-redis/redis/v7"
    "git.corp.kuaishou.com/infra/infra-framework-go.git/kedis"
)

type RedisClient struct {
    kedis *kedis.Kedis
}

func NewRedisClient(kccRedisResourceName string) (*RedisClient, error) {
    ops := kedis.Options{
        DialTimeout:        time.Second * 3,
        ReadTimeout:        time.Second * 2,
        IdleTimeout:        time.Minute,
        IdleCheckFrequency: time.Minute,
        MinIdleConns:       2,
        PoolSize:           10, // 连接池大小
    }

    k1, err := kedis.NewKedisWithOptions(kccRedisResourceName, ops)
    if err != nil {
        log.Fatal(err)
    }
    return &RedisClient{kedis: k1}, nil
}

// 拿到标准 go-redis Cmdable，之后所有操作都是原生 go-redis v7 API
func (c *RedisClient) GetClient() redis.Cmdable {
    return c.kedis.GetClient()
}

// 单测使用
func NewFakeRedisClient(_ string) (*RedisClient, error) {
    return &RedisClient{kedis: nil}, nil
}

func DemoRedisClient() (*RedisClient, error) {
    rc, err := NewRedisClient("metaManager") // "metaManager" 是 KCC 资源名
    if err != nil || rc == nil {
        return nil, fmt.Errorf("failed to new redis client: %v", err)
    }
    return rc, nil
}
```

关键点：

1. 入口是 `kedis.NewKedisWithOptions(资源名, options)`
2. 通过 `kedis.GetClient()` 拿到 `redis.Cmdable`，之后所有 `Get / Set / SetNX / Del / Eval / Script` 均使用 **go-redis v7 原生 API**
3. 常用 `Options` 字段：`DialTimeout / ReadTimeout / IdleTimeout / IdleCheckFrequency / MinIdleConns / PoolSize`

## 4. 配置项定义

`pkg/config/config.go` 中：

```go
type Redis struct {
    ResourceName string `json:"resource_name" yaml:"resource_name"` // KCC 资源名
    Prefix       string `json:"prefix"        yaml:"prefix"`        // key 前缀（可选）
}
```

对应 yaml：

```yaml
redis:
  resource_name: metaManager
  prefix: env-meta-
```

## 5. 服务启动时初始化

`cmd/manager/app/server.go`：

```go
kccRedisResourceName := cfg.Redis.ResourceName
if kccRedisResourceName == "" {
    return fmt.Errorf("redis resource name can not be empty")
}
redisClient, err := client.NewRedisClient(kccRedisResourceName)
if err != nil {
    return err
}
// 注入到依赖容器
deps.InitDependencies(cfg, storeDB, redisClient, rcClient)
```

## 6. 典型业务用法

### 6.1 普通 KV 缓存

参考 `pkg/cache/env_meta.go`：

```go
// 读
result := c.redisClient.GetClient().Get(key)
if result.Err() != nil { return nil, result.Err() }
value := result.Val()

// 写（带 TTL）
_, err = c.redisClient.GetClient().
    Set(key, value, time.Duration(ttlSeconds)*time.Second).
    Result()
```

建议 key 拼接时带业务前缀，便于排查，例如：

```go
func (c *RedisCache) envMetaKey(region string, envID uint64) string {
    return fmt.Sprintf("env-meta-%v-%v", region, envID)
}
```

### 6.2 分布式锁（Redlock 简化版）

参考 `pkg/lock/redis_lock.go`，核心机制是 `SetNX + Lua 脚本` 实现原子性：

```go
// 获取锁
ok, err := lc.redis.GetClient().SetNX(key, token, ttl).Result()

// 释放 / 续期 / 查询 TTL 用 Lua 保证原子性
var luaRelease = redis.NewScript(`
    if redis.call("get", KEYS[1]) == ARGV[1] then
        return redis.call("del", KEYS[1])
    else
        return 0
    end
`)
res, err := luaRelease.Run(client, []string{key}, token).Result()
```

meta-manager 中提供了完整的 `Obtain / Release / Refresh / GetTTL` 接口，可直接借鉴复用。

### 6.3 单元测试

- 生产/联调：`client.NewRedisClient("<KCC 资源名>")`
- 单测：`client.NewFakeRedisClient(...)`，或使用 `miniredis` 之类工具打桩

## 7. 接入新项目的最小步骤

1. 找中间件 / SRE 同学在 **KCC 平台**申请（或复用）一个 Redis 资源，拿到 `resourceName`
2. `go.mod` 引入 `git.corp.kuaishou.com/infra/infra-framework-go.git/kedis` 与 `github.com/go-redis/redis/v7`
3. 拷贝上述 `RedisClient` 薄封装到新项目 `pkg/client/redis.go`
4. 在配置文件（yaml/json）中加入 `redis.resource_name`
5. 在服务启动入口调用 `NewRedisClient(cfg.Redis.ResourceName)` 并注入到依赖
6. 业务代码中通过 `redisClient.GetClient()` 使用 go-redis v7 原生 API
7. 部署环境需保证能访问 **kess**（内网环境通常已默认满足）

## 8. 参考文件清单（meta-manager）

| 用途 | 文件 |
|------|------|
| 客户端封装 | `pkg/client/redis.go` |
| 配置结构 | `pkg/config/config.go`（`type Redis struct`） |
| 服务启动初始化 | `cmd/manager/app/server.go` |
| KV 缓存示例 | `pkg/cache/cache.go`、`pkg/cache/env_meta.go` |
| 分布式锁 | `pkg/lock/redis_lock.go`、`pkg/lock/election.go` |
| 单测样例 | `pkg/lock/lock_test.go`、`pkg/testing/env_init.go` |

## 9. 注意事项

- **不要**在业务代码中直接依赖 `kedis` 包，统一走项目内的 `RedisClient` 封装，方便替换与打桩
- 连接池 `PoolSize` 依据并发量调整，默认 10 适合中小并发
- 关键写路径建议加重试（参考 `SetEnvMetaCache` 中的 `maxRetry := 3`），并在最终失败时发告警
- Lua 脚本用于保证「读-判断-写」的原子性，涉及并发场景（锁、幂等计数等）建议优先考虑
- 单个 Redis 资源可能被多业务共享，务必使用带业务/环境前缀的 key，避免冲突
