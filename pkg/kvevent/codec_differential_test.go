// codec_differential_test.go 保留旧 Decoder 实现作为参考，对新 Decoder 做差分校验。
//
// 差分策略：
//   - valid corpus：新旧 Decoder 都必须成功，且 reflect.DeepEqual 结果一致。
//   - malformed corpus：新旧 Decoder 必须同时失败或同时成功；不比较返回值。
//   - 短时 fuzz：随机扰动合法 payload 的字节，校验新旧成功/失败一致。
//
// 注意：新 Decoder 比旧更严格——它拒绝尾部多余数据，旧 Decoder 会静默忽略。
// 因此 trailing-data 不放入「必须一致」的 malformed corpus，单独由
// TestDecodeBatchRejectsTrailingData 验证新 Decoder 的严格行为。
// fuzz 中遇到 trailing-data 差异时通过 hasTrailingBytes 精确识别并跳过。
package kvevent

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

// decodeBatchLegacy 是优化前的 DecodeBatch 实现，保留在此测试文件中作为
// 差分校验的参考。它通过 []msgpack.RawMessage 做多层中转解码。
// 不得修改本函数：它是基准对照，修改会使差分失去意义。
func decodeBatchLegacy(payload []byte) (KVEventBatch, error) {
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
		event, err := decodeEventLegacy(rawEvent)
		if err != nil {
			return KVEventBatch{}, fmt.Errorf("decode event[%d]: %w", i, err)
		}
		batch.Events = append(batch.Events, event)
	}
	return batch, nil
}

func decodeEventLegacy(raw msgpack.RawMessage) (KVEvent, error) {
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
		return decodeBlockStoredLegacy(fields)
	case KindBlockRemoved:
		return decodeBlockRemovedLegacy(fields)
	case KindAllBlocksCleared:
		return decodeAllBlocksClearedLegacy(fields)
	default:
		return KVEvent{}, fmt.Errorf("unknown event tag %q", tag)
	}
}

func decodeBlockStoredLegacy(fields []msgpack.RawMessage) (KVEvent, error) {
	if len(fields) != 7 {
		return KVEvent{}, fmt.Errorf("BlockStored expects 7 fields, got %d", len(fields))
	}
	event := KVEvent{Kind: KindBlockStored}
	if err := msgpack.Unmarshal(fields[1], &event.Hashes); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored hashes: %w", err)
	}
	if err := decodeNullableInt64Legacy(fields[2], &event.Parent); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored parent: %w", err)
	}
	if err := msgpack.Unmarshal(fields[3], &event.TokenIDs); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored token_ids: %w", err)
	}
	if err := msgpack.Unmarshal(fields[4], &event.BlockSize); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored block_size: %w", err)
	}
	if err := decodeNullableInt64Legacy(fields[5], &event.LoraID); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored lora_id: %w", err)
	}
	if err := msgpack.Unmarshal(fields[6], &event.Medium); err != nil {
		return KVEvent{}, fmt.Errorf("BlockStored medium: %w", err)
	}
	return event, nil
}

func decodeBlockRemovedLegacy(fields []msgpack.RawMessage) (KVEvent, error) {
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

func decodeAllBlocksClearedLegacy(fields []msgpack.RawMessage) (KVEvent, error) {
	if len(fields) != 1 {
		return KVEvent{}, fmt.Errorf("AllBlocksCleared expects 1 field, got %d", len(fields))
	}
	return KVEvent{Kind: KindAllBlocksCleared}, nil
}

func decodeNullableInt64Legacy(raw msgpack.RawMessage, dst **int64) error {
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

// ── valid corpus ─────────────────────────────────────────────────────────────

// validCorpusCases 返回一组合法 payload。新旧 Decoder 都必须成功，
// 且结果 reflect.DeepEqual 一致。
func validCorpusCases(t *testing.T) []struct {
	name    string
	payload []byte
} {
	t.Helper()
	var cases []struct {
		name    string
		payload []byte
	}

	// 1. 全类型混合：根块、有 parent 的块、BlockRemoved、AllBlocksCleared。
	cases = append(cases, struct {
		name    string
		payload []byte
	}{
		"all-kinds",
		encodeBatch(t, 1721835000.5, []interface{}{
			[]interface{}{"BlockStored", []int64{101}, nil, []uint32{1, 2, 3}, 16, nil, "GPU"},
			[]interface{}{"BlockStored", []int64{102}, int64(101), []uint32{4, 5, 6}, 16, int64(7), "GPU"},
			[]interface{}{"BlockRemoved", []int64{101, 102}, "GPU"},
			[]interface{}{"AllBlocksCleared"},
		}, 0),
	})

	// 2. 空 events 数组。
	cases = append(cases, struct {
		name    string
		payload []byte
	}{
		"empty-events",
		encodeBatch(t, 0.0, []interface{}{}, 0),
	})

	// 3. parent 为 0 的根块（验证 0 不被误判为 nil）。
	zero := int64(0)
	cases = append(cases, struct {
		name    string
		payload []byte
	}{
		"parent-zero",
		encodeBatch(t, 1.0, []interface{}{
			[]interface{}{"BlockStored", []int64{42}, &zero, []uint32{1}, 16, nil, "GPU"},
		}, 0),
	})

	// 4. 多 hash 单 event。
	cases = append(cases, struct {
		name    string
		payload []byte
	}{
		"multi-hash",
		encodeBatch(t, 1.0, []interface{}{
			[]interface{}{"BlockStored", []int64{1, 2, 3, 4, 5}, nil, []uint32{1}, 16, nil, "GPU"},
		}, 3),
	})

	// 5. ts 为整数编码（msgpack 可能用 int 而非 float）。
	cases = append(cases, struct {
		name    string
		payload []byte
	}{
		"integer-ts",
		mustMarshalOuter(t, []interface{}{int64(1721835000), []interface{}{}, int64(0)}),
	})

	// 6. attn_dp_rank 为负数。
	cases = append(cases, struct {
		name    string
		payload []byte
	}{
		"negative-rank",
		encodeBatch(t, 1.0, []interface{}{}, -7),
	})

	// 7. 大 hash 值（接近 int64 上限）。
	cases = append(cases, struct {
		name    string
		payload []byte
	}{
		"large-hash",
		encodeBatch(t, 1.0, []interface{}{
			[]interface{}{"BlockStored", []int64{1 << 62}, nil, []uint32{1}, 16, nil, "GPU"},
		}, 0),
	})

	// 8. 4000 events × 1 hash（对齐线上主场景）。
	events := make([]interface{}, 4000)
	for i := range 4000 {
		events[i] = []interface{}{"BlockStored", []int64{int64(i + 1)}, nil, []uint32{1, 2, 3, 4}, 16, nil, "GPU"}
	}
	cases = append(cases, struct {
		name    string
		payload []byte
	}{
		"4000-events-one-hash",
		encodeBatch(t, 1.0, events, 0),
	})

	return cases
}

func TestDecodeBatchDifferentialValid(t *testing.T) {
	for _, c := range validCorpusCases(t) {
		t.Run(c.name, func(t *testing.T) {
			got, gotErr := DecodeBatch(c.payload)
			want, wantErr := decodeBatchLegacy(c.payload)
			if (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("error mismatch: new=%v old=%v", gotErr, wantErr)
			}
			if gotErr != nil {
				return
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("result mismatch:\nnew=%+v\nold=%+v", got, want)
			}
		})
	}
}

// ── malformed corpus ──────────────────────────────────────────────────────────

// malformedCorpusCases 返回一组非法 payload。新旧 Decoder 必须同时成功或失败。
// 不包含 trailing-data 场景：旧 Decoder 会静默忽略尾部多余字节，新 Decoder 会拒绝，
// 两者行为不一致，由 TestDecodeBatchRejectsTrailingData 单独验证新 Decoder 的严格行为。
func malformedCorpusCases(t *testing.T) []struct {
	name    string
	payload []byte
} {
	t.Helper()
	return []struct {
		name    string
		payload []byte
	}{
		{"not-msgpack", []byte{0xc1}},
		{"wrong-arity-2", mustMarshalOuter(t, []interface{}{1.0, []interface{}{}})},
		{"wrong-arity-4", mustMarshalOuter(t, []interface{}{1.0, []interface{}{}, 0, 0})},
		{"unknown-tag", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockMoved", []int64{1}}}, 0)},
		{"stored-too-few", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", []int64{1}, nil, []uint32{1}, 16}}, 0)},
		{"stored-too-many", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", []int64{1}, nil, []uint32{1}, 16, nil, "GPU", "extra"}}, 0)},
		{"removed-too-few", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockRemoved", []int64{1}}}, 0)},
		{"removed-too-many", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockRemoved", []int64{1}, "GPU", "extra"}}, 0)},
		{"cleared-too-many", encodeBatch(t, 1.0, []interface{}{[]interface{}{"AllBlocksCleared", "extra"}}, 0)},
		{"empty-event", encodeBatch(t, 1.0, []interface{}{[]interface{}{}}, 0)},
		{"nil-events", mustMarshalOuter(t, []interface{}{1.0, nil, 0})},
		{"event-not-array", encodeBatch(t, 1.0, []interface{}{42}, 0)},
		{"tag-not-string", encodeBatch(t, 1.0, []interface{}{[]interface{}{42, []int64{1}}}, 0)},
		{"hashes-not-array", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", 42, nil, []uint32{1}, 16, nil, "GPU"}}, 0)},
		{"hash-not-int", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", []interface{}{"string"}, nil, []uint32{1}, 16, nil, "GPU"}}, 0)},
		{"parent-not-int", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", []int64{1}, "string", []uint32{1}, 16, nil, "GPU"}}, 0)},
		{"token-ids-not-array", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", []int64{1}, nil, 42, 16, nil, "GPU"}}, 0)},
		{"block-size-not-int", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", []int64{1}, nil, []uint32{1}, "string", nil, "GPU"}}, 0)},
		{"medium-not-string", encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", []int64{1}, nil, []uint32{1}, 16, nil, 42}}, 0)},
		{"ts-string", mustMarshalOuter(t, []interface{}{"not-a-number", []interface{}{}, 0})},
		{"truncated-outer", []byte{0x93}}, // fixarray(3) but no elements follow
		{"empty-payload", nil},
	}
}

func TestDecodeBatchDifferentialMalformed(t *testing.T) {
	for _, c := range malformedCorpusCases(t) {
		t.Run(c.name, func(t *testing.T) {
			got, gotErr := DecodeBatch(c.payload)
			want, wantErr := decodeBatchLegacy(c.payload)
			if (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("error mismatch on %q: new=%v old=%v\nnew result=%+v\nold result=%+v",
					c.name, gotErr, wantErr, got, want)
			}
		})
	}
}

// ── trailing data：新 Decoder 必须拒绝，旧 Decoder 会忽略 ───────────────────

func TestDecodeBatchRejectsTrailingData(t *testing.T) {
	valid := encodeBatch(t, 1.0, []interface{}{
		[]interface{}{"BlockStored", []int64{1}, nil, []uint32{1}, 16, nil, "GPU"},
	}, 0)
	// 追加一个 fixint 0x00 字节作为尾部多余数据。
	withTrailing := append(append([]byte{}, valid...), 0x00)

	// 新 Decoder 必须失败。
	if _, err := DecodeBatch(withTrailing); err == nil {
		t.Fatal("new decoder must reject trailing data")
	}
	// 旧 Decoder 会成功（静默忽略尾部），这是已知差异，不影响正确性：
	// 新实现更严格，符合「尾部多余数据仍必须失败」的要求。
	if _, err := decodeBatchLegacy(withTrailing); err != nil {
		t.Logf("legacy decoder rejected trailing data (expected to ignore): %v", err)
	}
}

// ── 短时 fuzz：随机扰动合法 payload ───────────────────────────────────────────

func FuzzDecodeBatchDifferential(f *testing.F) {
	// 种子：合法 payload 的若干变体。
	f.Add(encodeBatchFuzz(f, 1.0, []interface{}{
		[]interface{}{"BlockStored", []int64{1}, nil, []uint32{1}, 16, nil, "GPU"},
	}, 0))
	f.Add(encodeBatchFuzz(f, 1.0, []interface{}{
		[]interface{}{"BlockStored", []int64{1}, int64(1), []uint32{1}, 16, int64(7), "GPU"},
		[]interface{}{"BlockRemoved", []int64{1}, "GPU"},
		[]interface{}{"AllBlocksCleared"},
	}, 3))
	f.Add(encodeBatchFuzz(f, 1721835000.5, []interface{}{}, -1))

	f.Fuzz(func(t *testing.T, data []byte) {
		got, gotErr := DecodeBatch(data)
		want, wantErr := decodeBatchLegacy(data)
		if (gotErr == nil) == (wantErr == nil) {
			// 成功/失败一致：成功时还要比较结果。
			if gotErr != nil {
				return
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("result mismatch:\nnew=%+v\nold=%+v\npayload=%x", got, want, data)
			}
			return
		}
		// 成功/失败不一致。唯一允许的差异：旧 Decoder 成功但新 Decoder 失败，
		// 且原因是 data 有尾部多余字节（新 Decoder 严格拒绝）。
		if gotErr != nil && wantErr == nil && hasTrailingBytes(data) {
			return
		}
		t.Fatalf("error mismatch: new=%v old=%v\npayload=%x", gotErr, wantErr, data)
	})
}

// hasTrailingBytes 用低层 Decoder 按 KVEventBatch 结构（外层 3 元素 array：
// ts, events, attn_dp_rank）消费 data，然后检查是否有残留字节。
// 如果有残留，说明 data 是「合法 batch + 尾部多余字节」，新 Decoder 拒绝它是预期行为。
func hasTrailingBytes(data []byte) bool {
	dec := msgpack.NewDecoder(bytes.NewReader(data))
	n, err := dec.DecodeArrayLen()
	if err != nil || n != 3 {
		return false
	}
	// ts
	if _, err := dec.DecodeFloat64(); err != nil {
		return false
	}
	// events
	eventCount, err := dec.DecodeArrayLen()
	if err != nil || eventCount < 0 {
		return false
	}
	for i := 0; i < eventCount; i++ {
		if err := dec.Skip(); err != nil {
			return false
		}
	}
	// attn_dp_rank
	if _, err := dec.DecodeInt(); err != nil {
		return false
	}
	// 检查是否有残留字节：PeekCode 返回 io.EOF 表示无残留。
	_, err = dec.PeekCode()
	return err == nil
}

func encodeBatchFuzz(f *testing.F, ts float64, events []interface{}, rank int) []byte {
	f.Helper()
	payload, err := msgpack.Marshal([]interface{}{ts, events, rank})
	if err != nil {
		f.Fatalf("marshal: %v", err)
	}
	return payload
}

// mustMarshalOuter 编码外层 array 但允许元素类型混合，用于构造旧 Decoder 也能
// 接受的特殊合法/非法 payload（如整数 ts、nil events）。
func mustMarshalOuter(t *testing.T, outer []interface{}) []byte {
	t.Helper()
	payload, err := msgpack.Marshal(outer)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return payload
}
