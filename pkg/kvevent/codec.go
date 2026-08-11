// codec.go 把 SGLang 引擎的原生 msgpack wire format 解成结构化的 KVEventBatch。
//
// Payload 是两层异构数组：
//
//	外层 KVEventBatch = [ts, events, attn_dp_rank]
//	  ts           float64  批次时间戳
//	  events       []event  事件列表（tagged array，见下）
//	  attn_dp_rank int      attention data-parallel rank
//
//	内层每个 event 是 tagged array，首元素是字符串 tag，决定后续字段：
//	  BlockStored      = [tag, hashes, parent, token_ids, block_size, lora_id, medium]  (7)
//	  BlockRemoved     = [tag, block_hashes, medium]                                    (3)
//	  AllBlocksCleared = [tag]                                                          (1)
//
// KV block 本质是链式哈希（block.parent 指向前一个 block），事件间有因果依赖，
// 所以解码遵循「全有或全无」：batch 内任意事件解码失败或出现未知 tag，
// 整条 batch 返回 error（由 handler 转成 Drop），缺口靠 Sequence gap 重放兜底。
//
// 实现使用 vmihailenco/msgpack/v5 的低层 Decoder 单遍解析，避免
// Payload → []RawMessage → Event RawMessage → Field RawMessage 的多层中间复制。
package kvevent

import (
	"bytes"
	"fmt"
	"io"

	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

// DecodeBatch 从传输信封的 Payload 解出结构化的 KVEventBatch。
// 任意一层/任意一个事件解码失败都会返回 error，调用方应据此整条 Drop。
func DecodeBatch(payload []byte) (KVEventBatch, error) {
	dec := msgpack.NewDecoder(bytes.NewReader(payload))

	// 外层是 3 元素异构数组。DecodeArrayLen 返回 -1 表示 nil 数组，视为 arity 错误。
	n, err := dec.DecodeArrayLen()
	if err != nil {
		return KVEventBatch{}, fmt.Errorf("decode batch: %w", err)
	}
	if n != 3 {
		return KVEventBatch{}, fmt.Errorf("decode batch: expected 3 elements, got %d", n)
	}

	var batch KVEventBatch
	// ts 字段：msgpack 可能编码为 float32/float64 或 int，DecodeFloat64 统一处理。
	if batch.Ts, err = dec.DecodeFloat64(); err != nil {
		return KVEventBatch{}, fmt.Errorf("decode batch ts: %w", err)
	}

	// events 数组：先取长度，预分配 Events 切片，再逐个解码。
	eventCount, err := dec.DecodeArrayLen()
	if err != nil {
		return KVEventBatch{}, fmt.Errorf("decode batch events: %w", err)
	}
	if eventCount < 0 {
		return KVEventBatch{}, fmt.Errorf("decode batch events: nil array")
	}
	batch.Events = make([]KVEvent, 0, eventCount)
	for i := 0; i < eventCount; i++ {
		event, err := decodeEvent(dec, i)
		if err != nil {
			return KVEventBatch{}, err
		}
		batch.Events = append(batch.Events, event)
	}

	// attn_dp_rank：DecodeInt 接受任意 msgpack int 编码并转成 Go int。
	if batch.AttnDpRank, err = dec.DecodeInt(); err != nil {
		return KVEventBatch{}, fmt.Errorf("decode batch attn_dp_rank: %w", err)
	}

	// 尾部多余数据必须失败：PeekCode 在流末尾返回 io.EOF；任何其他代码意味着残留字节。
	if _, err := dec.PeekCode(); err != io.EOF {
		if err == nil {
			return KVEventBatch{}, fmt.Errorf("decode batch: trailing data")
		}
		return KVEventBatch{}, fmt.Errorf("decode batch: %w", err)
	}

	return batch, nil
}

// decodeEvent 解一个 tagged array：先读数组长度和首元素 tag，再按 tag 分发剩余字段。
// 数组长度即字段总数（含 tag），由调用方已读出，传入 n。
func decodeEvent(dec *msgpack.Decoder, index int) (KVEvent, error) {
	n, err := dec.DecodeArrayLen()
	if err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d]: %w", index, err)
	}
	if n <= 0 {
		return KVEvent{}, fmt.Errorf("decode event[%d]: empty array", index)
	}

	tag, err := dec.DecodeString()
	if err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] tag: %w", index, err)
	}

	remaining := n - 1 // tag 之后的字段数
	switch EventKind(tag) {
	case KindBlockStored:
		return decodeBlockStored(dec, remaining, index)
	case KindBlockRemoved:
		return decodeBlockRemoved(dec, remaining, index)
	case KindAllBlocksCleared:
		return decodeAllBlocksCleared(dec, remaining, index)
	default:
		// 未知 tag 通常意味着引擎侧升级了协议、加了新事件类型而消费端未跟上，
		// 需要人介入对齐，因此整条失败并明确暴露，而不是静默跳过。
		return KVEvent{}, fmt.Errorf("decode event[%d]: unknown tag %q", index, tag)
	}
}

// BlockStored = [tag, hashes, parent, token_ids, block_size, lora_id, medium] (7 字段，remaining=6)
func decodeBlockStored(dec *msgpack.Decoder, remaining, index int) (KVEvent, error) {
	const want = 6
	if remaining != want {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored: expected %d fields after tag, got %d", index, want, remaining)
	}
	event := KVEvent{Kind: KindBlockStored}

	// hashes: []int64
	hashLen, err := dec.DecodeArrayLen()
	if err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored hashes: %w", index, err)
	}
	if hashLen < 0 {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored hashes: nil array", index)
	}
	event.Hashes = make([]int64, 0, hashLen)
	for j := 0; j < hashLen; j++ {
		h, err := dec.DecodeInt64()
		if err != nil {
			return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored hashes[%d]: %w", index, j, err)
		}
		event.Hashes = append(event.Hashes, h)
	}

	// parent: *int64 (nullable)
	if err := decodeNullableInt64(dec, &event.Parent); err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored parent: %w", index, err)
	}

	// token_ids: []uint32
	tokenLen, err := dec.DecodeArrayLen()
	if err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored token_ids: %w", index, err)
	}
	if tokenLen < 0 {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored token_ids: nil array", index)
	}
	event.TokenIDs = make([]uint32, 0, tokenLen)
	for j := 0; j < tokenLen; j++ {
		t, err := dec.DecodeUint32()
		if err != nil {
			return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored token_ids[%d]: %w", index, j, err)
		}
		event.TokenIDs = append(event.TokenIDs, t)
	}

	// block_size: int
	if event.BlockSize, err = dec.DecodeInt(); err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored block_size: %w", index, err)
	}

	// lora_id: *int64 (nullable)
	if err := decodeNullableInt64(dec, &event.LoraID); err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored lora_id: %w", index, err)
	}

	// medium: string
	if event.Medium, err = dec.DecodeString(); err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockStored medium: %w", index, err)
	}

	return event, nil
}

// BlockRemoved = [tag, block_hashes, medium] (3 字段，remaining=2)
func decodeBlockRemoved(dec *msgpack.Decoder, remaining, index int) (KVEvent, error) {
	const want = 2
	if remaining != want {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockRemoved: expected %d fields after tag, got %d", index, want, remaining)
	}
	event := KVEvent{Kind: KindBlockRemoved}

	hashLen, err := dec.DecodeArrayLen()
	if err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockRemoved block_hashes: %w", index, err)
	}
	if hashLen < 0 {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockRemoved block_hashes: nil array", index)
	}
	event.Hashes = make([]int64, 0, hashLen)
	for j := 0; j < hashLen; j++ {
		h, err := dec.DecodeInt64()
		if err != nil {
			return KVEvent{}, fmt.Errorf("decode event[%d] BlockRemoved block_hashes[%d]: %w", index, j, err)
		}
		event.Hashes = append(event.Hashes, h)
	}

	if event.Medium, err = dec.DecodeString(); err != nil {
		return KVEvent{}, fmt.Errorf("decode event[%d] BlockRemoved medium: %w", index, err)
	}
	return event, nil
}

// AllBlocksCleared = [tag] (1 字段，remaining=0)
func decodeAllBlocksCleared(dec *msgpack.Decoder, remaining, index int) (KVEvent, error) {
	const want = 0
	if remaining != want {
		return KVEvent{}, fmt.Errorf("decode event[%d] AllBlocksCleared: expected %d fields after tag, got %d", index, want, remaining)
	}
	return KVEvent{Kind: KindAllBlocksCleared}, nil
}

// decodeNullableInt64 解一个可空的 int64：PeekCode 见 nil 则 DecodeNil，否则 DecodeInt64。
// 与旧 decoder 行为一致：msgpack nil（0xc0）→ nil 指针，否则填值。
func decodeNullableInt64(dec *msgpack.Decoder, dst **int64) error {
	code, err := dec.PeekCode()
	if err != nil {
		return err
	}
	if code == msgpcode.Nil {
		if err := dec.DecodeNil(); err != nil {
			return err
		}
		*dst = nil
		return nil
	}
	v, err := dec.DecodeInt64()
	if err != nil {
		return err
	}
	*dst = &v
	return nil
}
