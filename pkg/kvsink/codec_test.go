package kvsink

import (
	"testing"

	"git.corp.kuaishou.com/cloud/containercloud/lucario/pkg/kvcache"
)

func TestPlacementFieldRoundTrip(t *testing.T) {
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 3}

	field, err := placementField(worker, "GPU")
	if err != nil {
		t.Fatal(err)
	}
	if field != "engine-1|3|GPU" {
		t.Fatalf("field=%q, want engine-1|3|GPU", field)
	}

	gotWorker, gotMedium, err := parsePlacementField(field)
	if err != nil {
		t.Fatal(err)
	}
	if gotWorker != worker || gotMedium != "GPU" {
		t.Fatalf("parsed=(%+v, %q), want (%+v, GPU)", gotWorker, gotMedium, worker)
	}
}

func TestPlacementFieldRejectsSeparator(t *testing.T) {
	for _, tc := range []struct {
		name   string
		worker kvcache.WorkerKey
		medium string
	}{
		{"instance", kvcache.WorkerKey{InstanceName: "bad|name"}, "GPU"},
		{"medium", kvcache.WorkerKey{InstanceName: "engine-1"}, "bad|medium"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := placementField(tc.worker, tc.medium); err == nil {
				t.Fatal("expected separator rejection")
			}
		})
	}
}

// 元数据字段与 placement field 必须处于互斥的命名空间，否则恢复时会把
// __parent 误当成一条 placement。
func TestMetaFieldNamespaceIsDisjointFromPlacements(t *testing.T) {
	if !isMetaField(parentField) {
		t.Fatalf("%q must be recognized as meta field", parentField)
	}
	field, err := placementField(kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}, "GPU")
	if err != nil {
		t.Fatal(err)
	}
	if isMetaField(field) {
		t.Fatalf("placement field %q must not be treated as meta", field)
	}
}

// 这是本包最关键的编码约束：根节点与「父 hash 恰好为 0」必须可区分。
func TestEncodeParentDistinguishesRootFromZero(t *testing.T) {
	zero := kvcache.PrefixHash(0)

	rootValue := encodeParent(nil)
	zeroValue := encodeParent(&zero)
	if rootValue == zeroValue {
		t.Fatalf("root and zero parent both encode to %q", rootValue)
	}
	if rootValue != "" {
		t.Fatalf("root parent=%q, want empty string", rootValue)
	}

	decodedRoot, err := decodeParent(rootValue)
	if err != nil {
		t.Fatal(err)
	}
	if decodedRoot != nil {
		t.Fatalf("decoded root=%v, want nil", *decodedRoot)
	}

	decodedZero, err := decodeParent(zeroValue)
	if err != nil {
		t.Fatal(err)
	}
	if decodedZero == nil || *decodedZero != 0 {
		t.Fatalf("decoded zero=%v, want 0", decodedZero)
	}
}

func TestEncodeParentHandlesNegativeHash(t *testing.T) {
	// PrefixHash 保留了 wire 上的 int64 表达，负值是合法的。
	negative := kvcache.PrefixHash(-42)
	decoded, err := decodeParent(encodeParent(&negative))
	if err != nil {
		t.Fatal(err)
	}
	if decoded == nil || *decoded != -42 {
		t.Fatalf("decoded=%v, want -42", decoded)
	}
}

func TestDecodeParentRejectsMalformedValue(t *testing.T) {
	if _, err := decodeParent("not-a-number"); err == nil {
		t.Fatal("expected malformed parent rejection")
	}
}

func TestWorkerMemberRoundTrip(t *testing.T) {
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 7}

	member, err := workerMember(worker)
	if err != nil {
		t.Fatal(err)
	}
	got, err := parseWorkerMember(member)
	if err != nil {
		t.Fatal(err)
	}
	if got != worker {
		t.Fatalf("parsed=%+v, want %+v", got, worker)
	}
}

// 实例名里若含连字符或数字，不能干扰 rank 的解析。
func TestParseWorkerMemberUsesLastSeparator(t *testing.T) {
	got, err := parseWorkerMember("engine-1-rank|2")
	if err != nil {
		t.Fatal(err)
	}
	if got.InstanceName != "engine-1-rank" || got.AttnDPRank != 2 {
		t.Fatalf("parsed=%+v", got)
	}
}

func TestParseWorkerMemberRejectsMalformed(t *testing.T) {
	for _, member := range []string{"no-separator", "engine-1|abc"} {
		if _, err := parseWorkerMember(member); err == nil {
			t.Fatalf("expected rejection for %q", member)
		}
	}
}

func TestCursorRoundTrip(t *testing.T) {
	encoded := encodeCursor("healthy", 42)
	if encoded != "healthy|42" {
		t.Fatalf("encoded=%q, want healthy|42", encoded)
	}

	state, sequence, err := decodeCursor(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if state != "healthy" || sequence != 42 {
		t.Fatalf("decoded=(%q, %d), want (healthy, 42)", state, sequence)
	}
}

func TestCursorHandlesMaxUint64(t *testing.T) {
	const maxUint64 = ^uint64(0)
	_, sequence, err := decodeCursor(encodeCursor("stale", maxUint64))
	if err != nil {
		t.Fatal(err)
	}
	if sequence != maxUint64 {
		t.Fatalf("sequence=%d, want %d", sequence, maxUint64)
	}
}

func TestDecodeCursorRejectsMalformed(t *testing.T) {
	for _, value := range []string{"healthy", "healthy|abc", ""} {
		if _, _, err := decodeCursor(value); err == nil {
			t.Fatalf("expected rejection for %q", value)
		}
	}
}

func TestKeyspaceLayout(t *testing.T) {
	keys := newKeyspace("lucario-dev-")
	worker := kvcache.WorkerKey{InstanceName: "engine-1", AttnDPRank: 0}

	for _, tc := range []struct{ got, want string }{
		{keys.node(testModelName, 101), "lucario-dev-kv:model:bW9kZWwtYQ:node:101"},
		{keys.node(testModelName, -1), "lucario-dev-kv:model:bW9kZWwtYQ:node:-1"},
		{keys.worker(testModelName, worker), "lucario-dev-kv:model:bW9kZWwtYQ:worker:engine-1:0"},
		{keys.workers(testModelName), "lucario-dev-kv:model:bW9kZWwtYQ:workers"},
		{keys.cursorWorkers(testModelName), "lucario-dev-kv:model:bW9kZWwtYQ:cursor-workers"},
		{keys.cursor(testModelName, worker), "lucario-dev-kv:model:bW9kZWwtYQ:cursor:engine-1:0"},
		{keys.leaderEpoch(), "lucario-dev-kv:leader:epoch"},
	} {
		if tc.got != tc.want {
			t.Errorf("key=%q, want %q", tc.got, tc.want)
		}
	}
}

func TestModelNameCodecRoundTrip(t *testing.T) {
	for _, modelName := range []string{"model-a", "org/model:v2", "中文模型"} {
		encoded := encodeModelName(modelName)
		decoded, err := decodeModelName(encoded)
		if err != nil {
			t.Fatal(err)
		}
		if decoded != modelName {
			t.Fatalf("decoded=%q, want %q", decoded, modelName)
		}
	}
}

func TestParseNodeHashRoundTrip(t *testing.T) {
	keys := newKeyspace("p-")
	for _, hash := range []kvcache.PrefixHash{0, 101, -42} {
		got, err := parseNodeHash("p-", testModelName, keys.node(testModelName, hash))
		if err != nil {
			t.Fatal(err)
		}
		if got != hash {
			t.Fatalf("parsed=%d, want %d", got, hash)
		}
	}
}

func TestParseNodeHashRejectsForeignKey(t *testing.T) {
	if _, err := parseNodeHash("p-", testModelName, "p-kv:worker:engine-1:0"); err == nil {
		t.Fatal("expected rejection of non-node key")
	}
}

func TestParsePlacementFieldRejectsMalformed(t *testing.T) {
	for _, field := range []string{"engine-1|0", "engine-1", "engine-1|abc|GPU", "engine-1|0|"} {
		if _, _, err := parsePlacementField(field); err == nil {
			t.Fatalf("expected rejection for %q", field)
		}
	}
}
