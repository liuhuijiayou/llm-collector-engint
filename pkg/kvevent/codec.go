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
package kvevent

import (
	"fmt"

	"github.com/vmihailenco/msgpack/v5"
)

// DecodeBatch 从传输信封的 Payload 解出结构化的 KVEventBatch。
// 任意一层/任意一个事件解码失败都会返回 error，调用方应据此整条 Drop。
func DecodeBatch(payload []byte) (KVEventBatch, error) {
	// 外层是 3 元素异构数组，先拆成原始分段，再逐段按类型解。
	var raw []msgpack.RawMessage
	if err := msgpack.Unmarshal(payload, &raw); err != nil {
		return KVEventBatch{}, fmt.Errorf("decode batch: %w", err)
	}
	if len(raw) != 3 {
		return KVEventBatch{}, fmt.Errorf("decode batch: expected 3 elements, got %d", len(raw))
	}

	var batch KVEventBatch
	if err := msgpack.Unmarshal(raw[0], &batch.Ts); err != nil {
		return KVEventBatch{}, fmt.Errorf("decode batch ts: %w", err)
	}

	var rawEvents []msgpack.RawMessage
	if err := msgpack.Unmarshal(raw[1], &rawEvents); err != nil {
		return KVEventBatch{}, fmt.Errorf("decode batch events: %w", err)
	}
	if err := msgpack.Unmarshal(raw[2], &batch.AttnDpRank); err != nil {
		return KVEventBatch{}, fmt.Errorf("decode batch attn_dp_rank: %w", err)
	}

	batch.Events = make([]KVEvent, 0, len(rawEvents))
	for i, rawEvent := range rawEvents {
		event, err := decodeEvent(rawEvent)
		if err != nil {
			return KVEventBatch{}, fmt.Errorf("decode event[%d]: %w", i, err)
		}
		batch.Events = append(batch.Events, event)
	}
	return batch, nil
}

// decodeEvent 解一个 tagged array：先读首元素 tag，再按 tag 解剩余字段。
func decodeEvent(raw msgpack.RawMessage) (KVEvent, error) {
	var fields []msgpack.RawMessage
	if err := msgpack.Unmarshal(raw, &fields); err != nil {
		return KVEvent{}, fmt.Errorf("event is not an array: %w", err)
	}
	if len(fields) == 0 {
		return KVEvent{}, fmt.Errorf("event array is empty")
	}

	var tag string
	if err := msgpack.Unmarshal(fields[0], &tag); err != nil {
		return KVEvent{}, fmt.Errorf("event tag: %w", err)
	}

	switch EventKind(tag) {
	case KindBlockStored:
		return decodeBlockStored(fields)
	case KindBlockRemoved:
		return decodeBlockRemoved(fields)
	case KindAllBlocksCleared:
		return decodeAllBlocksCleared(fields)
	default:
		// 未知 tag 通常意味着引擎侧升级了协议、加了新事件类型而消费端未跟上，
		// 需要人介入对齐，因此整条失败并明确暴露，而不是静默跳过。
		return KVEvent{}, fmt.Errorf("unknown event tag %q", tag)
	}
}

// BlockStored = [tag, hashes, parent, token_ids, block_size, lora_id, medium] (7 字段)
func decodeBlockStored(fields []msgpack.RawMessage) (KVEvent, error) {
	if len(fields) != 7 {
		return KVEvent{}, fmt.Errorf("BlockStored expects 7 fields, got %d", len(fields))
	}
	event := KVEvent{Kind: KindBlockStored}
	if err := msgpack.Unmarshal(fields[1], &event.Hashes); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored hashes: %w", err)
	}
	if err := decodeNullableInt64(fields[2], &event.Parent); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored parent: %w", err)
	}
	if err := msgpack.Unmarshal(fields[3], &event.TokenIDs); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored token_ids: %w", err)
	}
	if err := msgpack.Unmarshal(fields[4], &event.BlockSize); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored block_size: %w", err)
	}
	if err := decodeNullableInt64(fields[5], &event.LoraID); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored lora_id: %w", err)
	}
	if err := msgpack.Unmarshal(fields[6], &event.Medium); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored medium: %w", err)
	}
	return event, nil
}

// BlockRemoved = [tag, block_hashes, medium] (3 字段)
func decodeBlockRemoved(fields []msgpack.RawMessage) (KVEvent, error) {
	if len(fields) != 3 {
		return KVEvent{}, fmt.Errorf("BlockRemoved expects 3 fields, got %d", len(fields))
	}
	event := KVEvent{Kind: KindBlockRemoved}
	if err := msgpack.Unmarshal(fields[1], &event.Hashes); err != nil {
		return KVEvent{}, fmt.Errorf("BlockRemoved block_hashes: %w", err)
	}
	if err := msgpack.Unmarshal(fields[2], &event.Medium); err != nil {
		return KVEvent{}, fmt.Errorf("BlockRemoved medium: %w", err)
	}
	return event, nil
}

// AllBlocksCleared = [tag] (1 字段)
func decodeAllBlocksCleared(fields []msgpack.RawMessage) (KVEvent, error) {
	if len(fields) != 1 {
		return KVEvent{}, fmt.Errorf("AllBlocksCleared expects 1 field, got %d", len(fields))
	}
	return KVEvent{Kind: KindAllBlocksCleared}, nil
}

// decodeNullableInt64 解一个可空的 int64：msgpack nil → nil 指针，否则填值。
func decodeNullableInt64(raw msgpack.RawMessage, dst **int64) error {
	// msgpack nil（0xc0）在解成 []RawMessage 时可能是空段或单字节 0xc0，都视为 nil。
	if len(raw) == 0 || (len(raw) == 1 && raw[0] == 0xc0) {
		*dst = nil
		return nil
	}
	var v int64
	if err := msgpack.Unmarshal(raw, &v); err != nil {
		return err
	}
	*dst = &v
	return nil
}
