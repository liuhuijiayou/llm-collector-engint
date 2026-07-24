package kvevent

import (
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

func encodeBatch(t *testing.T, ts float64, evs []interface{}, rank int) []byte {
	t.Helper()
	value, err := msgpack.Marshal([]interface{}{ts, evs, rank})
	if err != nil {
		t.Fatalf("encode batch: %v", err)
	}
	return value
}

func TestDecodeBatchAllKinds(t *testing.T) {
	payload := encodeBatch(t, 1721835000.5, []interface{}{
		// BlockStored: [tag, hashes, parent, token_ids, block_size, lora_id, medium]
		[]interface{}{"BlockStored", []int64{101}, nil, []uint32{1, 2, 3}, 16, nil, "GPU"},
		[]interface{}{"BlockStored", []int64{102}, int64(101), []uint32{4, 5, 6}, 16, int64(7), "GPU"},
		// BlockRemoved: [tag, block_hashes, medium]
		[]interface{}{"BlockRemoved", []int64{101, 102}, "GPU"},
		// AllBlocksCleared: [tag]
		[]interface{}{"AllBlocksCleared"},
	}, 0)

	batch, err := DecodeBatch(payload)
	if err != nil {
		t.Fatalf("DecodeBatch failed: %v", err)
	}
	if batch.Ts != 1721835000.5 || batch.AttnDpRank != 0 {
		t.Fatalf("batch header mismatch: %+v", batch)
	}
	if len(batch.Events) != 4 {
		t.Fatalf("expected 4 events, got %d", len(batch.Events))
	}

	// 事件1: 根块，parent/lora_id 为 nil
	e0 := batch.Events[0]
	if e0.Kind != KindBlockStored || len(e0.Hashes) != 1 || e0.Hashes[0] != 101 ||
		e0.Parent != nil || e0.LoraID != nil || e0.BlockSize != 16 || e0.Medium != "GPU" ||
		len(e0.TokenIDs) != 3 {
		t.Fatalf("event0 mismatch: %+v", e0)
	}
	// 事件2: parent=101, lora_id=7
	e1 := batch.Events[1]
	if e1.Parent == nil || *e1.Parent != 101 || e1.LoraID == nil || *e1.LoraID != 7 {
		t.Fatalf("event1 nullable mismatch: %+v", e1)
	}
	// 事件3: BlockRemoved
	e2 := batch.Events[2]
	if e2.Kind != KindBlockRemoved || len(e2.Hashes) != 2 || e2.Medium != "GPU" {
		t.Fatalf("event2 mismatch: %+v", e2)
	}
	// 事件4: AllBlocksCleared
	if batch.Events[3].Kind != KindAllBlocksCleared {
		t.Fatalf("event3 mismatch: %+v", batch.Events[3])
	}
}

func TestDecodeBatchRejectsInvalid(t *testing.T) {
	cases := map[string][]byte{
		"not-msgpack":      {0xc1},
		"wrong-arity":      mustMarshal(t, []interface{}{1.0, []interface{}{}}), // 只有 2 元素
		"unknown-tag":      encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockMoved", []int64{1}}}, 0),
		"stored-too-few":   encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockStored", []int64{1}, nil, []uint32{1}, 16}}, 0),
		"removed-too-few":  encodeBatch(t, 1.0, []interface{}{[]interface{}{"BlockRemoved", []int64{1}}}, 0),
		"cleared-too-many": encodeBatch(t, 1.0, []interface{}{[]interface{}{"AllBlocksCleared", "extra"}}, 0),
		"empty-event":      encodeBatch(t, 1.0, []interface{}{[]interface{}{}}, 0),
	}
	for name, payload := range cases {
		if _, err := DecodeBatch(payload); err == nil {
			t.Fatalf("case %q: expected decode error, got nil", name)
		}
	}
}

// 验证「部分事件失败 → 整条失败」：第 2 个事件字段数不对，整批必须失败。
func TestDecodeBatchPartialFailureRejectsWholeBatch(t *testing.T) {
	payload := encodeBatch(t, 1.0, []interface{}{
		[]interface{}{"BlockStored", []int64{101}, nil, []uint32{1}, 16, nil, "GPU"},        // 好
		[]interface{}{"BlockStored", []int64{102}, int64(101), []uint32{2}, 16},             // 坏：缺 2 字段
		[]interface{}{"BlockStored", []int64{103}, int64(102), []uint32{3}, 16, nil, "GPU"}, // 好
	}, 0)
	if _, err := DecodeBatch(payload); err == nil {
		t.Fatal("expected whole batch to fail when one event is malformed")
	}
}

func mustMarshal(t *testing.T, v interface{}) []byte {
	t.Helper()
	b, err := msgpack.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}
