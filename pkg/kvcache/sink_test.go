package kvcache

import (
	"errors"
	"sync"
	"testing"
	"time"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/consumer/events"
	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/cursor"
)

// recordingSink 记录收到的 delta，并可按需注入失败。
type recordingSink struct {
	deltas []StagedDelta
	err    error
}

type blockingModelSink struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingModelSink) Flush(delta StagedDelta) error {
	if delta.ModelName == "model-a" && len(delta.Puts) > 0 {
		s.once.Do(func() { close(s.started) })
		<-s.release
	}
	return nil
}

func TestModelTransactionIsolationDuringSlowFlush(t *testing.T) {
	svc := New(nil)
	sink := &blockingModelSink{started: make(chan struct{}), release: make(chan struct{})}
	svc.SetSink(sink)

	message := func(modelName, instance string, sequence uint64, payload []interface{}) events.KafkaKVEventMessage {
		msg := testMessage(t, instance, sequence, 0, payload)
		msg.ModelName = modelName
		return msg
	}
	assertDisposition(t, svc.Handle(message("model-a", "engine-a", 10,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	assertDisposition(t, svc.Handle(message("model-b", "engine-b", 10,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)

	modelADone := make(chan events.Result, 1)
	go func() {
		modelADone <- svc.Handle(message("model-a", "engine-a", 11,
			[]interface{}{storedEvent(101, nil)}), true)
	}()
	select {
	case <-sink.started:
	case <-time.After(time.Second):
		t.Fatal("model-a flush did not block")
	}

	queryDone := make(chan PrefixMatchResult, 1)
	go func() { queryDone <- svc.MatchPrefix("model-a", []PrefixHash{101}) }()
	select {
	case result := <-queryDone:
		if len(result.Matches) != 0 {
			t.Fatalf("query observed uncommitted model-a state: %+v", result.Matches)
		}
	case <-time.After(time.Second):
		t.Fatal("model-a query blocked on Redis flush")
	}

	resultB := svc.Handle(message("model-b", "engine-b", 11,
		[]interface{}{storedEvent(201, nil)}), true)
	assertDisposition(t, resultB, events.Ack)
	if matches := svc.MatchPrefix("model-b", []PrefixHash{201}).Matches; len(matches) != 1 {
		t.Fatalf("model-b write was blocked or lost: %+v", matches)
	}

	close(sink.release)
	select {
	case result := <-modelADone:
		assertDisposition(t, result, events.Ack)
	case <-time.After(time.Second):
		t.Fatal("model-a write did not resume")
	}
}

func (s *recordingSink) Flush(delta StagedDelta) error {
	if s.err != nil {
		return s.err
	}
	s.deltas = append(s.deltas, delta)
	return nil
}

// Consumer 只允许在 leader 上运行。若处理期间 lease 丢失，必须返回 Retry，
// 不能把“未写 Redis”当成成功并推进 cursor/offset。
func TestLeaseLossRetriesWithoutAdvancingCursor(t *testing.T) {
	svc := New(nil)
	sink := &recordingSink{}
	svc.SetSink(sink)

	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	result := svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), false)
	assertDisposition(t, result, events.Retry)

	if !errors.Is(result.Err, ErrLeaderLeaseLost) {
		t.Fatalf("error = %v, want ErrLeaderLeaseLost", result.Err)
	}
	if len(sink.deltas) != 1 {
		t.Fatalf("sink writes = %d, want only the initial clear", len(sink.deltas))
	}
	if matches := svc.MatchPrefix(testModelName, []PrefixHash{101}).Matches; len(matches) != 0 {
		t.Fatalf("lease-lost event leaked into memory: %+v", matches)
	}
	assertCursor(t, svc, cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 0}, cursor.StateHealthy, 10)
}

func TestLeaderPersistsEveryMutatingPath(t *testing.T) {
	svc := New(nil)
	sink := &recordingSink{}
	svc.SetSink(sink)

	// Clear Barrier 路径。
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	// Apply 路径。
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), true), events.Ack)
	// Synthetic 路径（sequence=0）。
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 0, 0,
		[]interface{}{storedEvent(102, nil)}), true), events.Ack)

	if len(sink.deltas) != 3 {
		t.Fatalf("leader produced %d Redis writes, want 3 (clear + apply + synthetic)", len(sink.deltas))
	}
	if !sink.deltas[0].Cleared {
		t.Fatal("first delta must be a clear")
	}
	if sink.deltas[1].SeqHi != 11 || sink.deltas[1].CursorState != "healthy" {
		t.Fatalf("apply delta cursor=%q|%d, want healthy|11", sink.deltas[1].CursorState, sink.deltas[1].SeqHi)
	}
	// 合成事件不参与连续序列，不能把 0 写成持久化基线。
	if sink.deltas[2].SeqHi != 11 {
		t.Fatalf("synthetic delta SeqHi=%d, want 11 (unchanged baseline)", sink.deltas[2].SeqHi)
	}
}

// flush 失败必须返回 Retry 且不推进 cursor，否则重投时会被判成 Duplicate
// 而直接 Ack，那批 delta 将永久不进 Redis。
func TestFlushFailureRetriesWithoutAdvancingCursor(t *testing.T) {
	svc := New(nil)
	sink := &recordingSink{}
	svc.SetSink(sink)
	key := cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 0}

	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)

	sink.err = errors.New("redis unavailable")
	result := svc.Handle(testMessage(t, "engine-a", 11, 0, []interface{}{storedEvent(101, nil)}), true)
	if result.Disposition != events.Retry {
		t.Fatalf("result=%+v, want Retry", result)
	}
	assertCursor(t, svc, key, cursor.StateHealthy, 10)
	if matches := svc.MatchPrefix(testModelName, []PrefixHash{101}).Matches; len(matches) != 0 {
		t.Fatalf("failed Store leaked into memory: %+v", matches)
	}

	// Redis 恢复后重投同一条消息：cursor 未推进，故仍判 Apply 并成功落地。
	sink.err = nil
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), true), events.Ack)
	assertCursor(t, svc, key, cursor.StateHealthy, 11)
}

// Clear Barrier 的 Redis 写入失败时，正式内存必须保留旧数据，直到重试成功。
func TestClearBarrierFlushFailureKeepsCursorUncommitted(t *testing.T) {
	svc := New(nil)
	sink := &recordingSink{}
	svc.SetSink(sink)
	key := cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 0}
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), true), events.Ack)

	sink.err = errors.New("redis unavailable")
	result := svc.Handle(testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true)
	if result.Disposition != events.Retry {
		t.Fatalf("result=%+v, want Retry", result)
	}
	assertServiceMatch(t, svc, worker, 1)
	assertCursor(t, svc, key, cursor.StateHealthy, 11)

	sink.err = nil
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	if matches := svc.MatchPrefix(testModelName, []PrefixHash{101}).Matches; len(matches) != 0 {
		t.Fatalf("successful Clear left stale memory: %+v", matches)
	}
	assertCursor(t, svc, key, cursor.StateHealthy, 1)
}

func TestRemoveFlushFailureKeepsDataForExactRetry(t *testing.T) {
	svc := New(nil)
	sink := &recordingSink{}
	svc.SetSink(sink)
	key := cursor.Key{ModelName: testModelName, InstanceName: "engine-a", AttnDPRank: 0}
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), true), events.Ack)

	sink.err = errors.New("redis unavailable")
	result := svc.Handle(testMessage(t, "engine-a", 12, 0,
		[]interface{}{removedEvent(101)}), true)
	assertDisposition(t, result, events.Retry)
	assertServiceMatch(t, svc, worker, 1)
	assertCursor(t, svc, key, cursor.StateHealthy, 11)

	sink.err = nil
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 12, 0,
		[]interface{}{removedEvent(101)}), true), events.Ack)
	if matches := svc.MatchPrefix(testModelName, []PrefixHash{101}).Matches; len(matches) != 0 {
		t.Fatalf("successful Remove left stale memory: %+v", matches)
	}
	assertCursor(t, svc, key, cursor.StateHealthy, 12)
	last := sink.deltas[len(sink.deltas)-1]
	if len(last.Drops) != 1 || last.Drops[0].Hash != 101 {
		t.Fatalf("retried Remove delta = %+v, want hash 101", last.Drops)
	}
}

// Duplicate 与 Stale 不修改内存，因此也不应产生 Redis 写入。
func TestNonMutatingDecisionsSkipRedis(t *testing.T) {
	svc := New(nil)
	sink := &recordingSink{}
	svc.SetSink(sink)

	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), true), events.Ack)
	before := len(sink.deltas)

	// Duplicate：sequence 已处理过。
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), true), events.Ack)
	// Gap 使流变 Stale，随后的增量被忽略。
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 13, 0,
		[]interface{}{storedEvent(103, int64Ptr(102))}), true), events.Ack)
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 14, 0,
		[]interface{}{storedEvent(104, int64Ptr(103))}), true), events.Ack)

	if len(sink.deltas) != before {
		t.Fatalf("non-mutating decisions produced %d extra writes", len(sink.deltas)-before)
	}
}

// 未启用 Layer E 时行为必须与引入前完全一致。
func TestNilSinkKeepsLegacyBehaviour(t *testing.T) {
	svc := New(nil)
	worker := WorkerKey{InstanceName: "engine-a", AttnDPRank: 0}

	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), true), events.Ack)
	assertServiceMatch(t, svc, worker, 1)
}

// Clear 产生的 delta 必须精确列出被删 (hash, medium)，Layer E 才能免于
// SMEMBERS 回查，也才能删掉设计文档里那个会阻塞 Redis 的 Lua 脚本。
func TestClearDeltaCarriesPreciseDrops(t *testing.T) {
	svc := New(nil)
	sink := &recordingSink{}
	svc.SetSink(sink)

	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 10, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 11, 0,
		[]interface{}{storedEvent(101, nil)}), true), events.Ack)
	assertDisposition(t, svc.Handle(testMessage(t, "engine-a", 1, 0,
		[]interface{}{[]interface{}{"AllBlocksCleared"}}), true), events.Ack)

	last := sink.deltas[len(sink.deltas)-1]
	if !last.Cleared {
		t.Fatal("last delta must be a clear")
	}
	if len(last.Drops) != 1 || last.Drops[0].Hash != 101 {
		t.Fatalf("clear drops=%+v, want hash 101", last.Drops)
	}
	if !last.Drops[0].NodeRemoved {
		t.Fatal("NodeRemoved must be true once the only placement is gone")
	}
}
