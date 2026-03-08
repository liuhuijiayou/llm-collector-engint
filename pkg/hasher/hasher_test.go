package hasher

import (
	"testing"
)

// Test vectors generated from SGLang's Python implementation.
func TestHashBlock(t *testing.T) {
	tests := []struct {
		name      string
		tokenIDs  []int
		priorHash string
		wantHash  string
	}{
		{
			name:     "basic tokens no prior",
			tokenIDs: []int{1, 2, 3, 4},
			wantHash: "cf97adeedb59e05bfd73a2b4c2a8885708c4f4f70c84c64b27120e72ab733b72",
		},
		{
			name:      "tokens with prior hash",
			tokenIDs:  []int{5, 6, 7, 8},
			priorHash: "cf97adeedb59e05bfd73a2b4c2a8885708c4f4f70c84c64b27120e72ab733b72",
			wantHash:  "4ebfa8a1f3c341517621838c6e1b9aa350307e3f00b3cbd1a07ef740f54396d6",
		},
		{
			name:     "empty tokens",
			tokenIDs: []int{},
			wantHash: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		},
		{
			name:     "large token ID",
			tokenIDs: []int{65535},
			wantHash: "08efea1c0957a5a1fe019e6edb21fdc9fbe5de2213487eab7a05e06eca1c9784",
		},
		{
			name:     "zero token",
			tokenIDs: []int{0},
			wantHash: "df3f619804a92fdb4057192dc43dd748ea778adc52bc498ce80524c014b81119",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := HashBlock(tt.tokenIDs, tt.priorHash)
			if err != nil {
				t.Fatalf("HashBlock() error = %v", err)
			}
			if got != tt.wantHash {
				t.Errorf("HashBlock() = %s, want %s", got, tt.wantHash)
			}
		})
	}
}

func TestHashToInt64(t *testing.T) {
	tests := []struct {
		name    string
		hexStr  string
		want    int64
	}{
		{
			name:   "positive value",
			hexStr: "4ebfa8a1f3c341517621838c6e1b9aa350307e3f00b3cbd1a07ef740f54396d6",
			want:   5674439469042975057,
		},
		{
			name:   "negative value (overflow)",
			hexStr: "cf97adeedb59e05bfd73a2b4c2a8885708c4f4f70c84c64b27120e72ab733b72",
			want:   -3488128144981237669,
		},
		{
			name:   "negative value (token 0)",
			hexStr: "df3f619804a92fdb4057192dc43dd748ea778adc52bc498ce80524c014b81119",
			want:   -2360060374177730597,
		},
		{
			name:   "sha256 of empty (negative)",
			hexStr: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			want:   -2039914840885289964,
		},
		{
			name:   "positive small value",
			hexStr: "08efea1c0957a5a1fe019e6edb21fdc9fbe5de2213487eab7a05e06eca1c9784",
			want:   643990677873993121,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := HashToInt64(tt.hexStr)
			if err != nil {
				t.Fatalf("HashToInt64() error = %v", err)
			}
			if got != tt.want {
				t.Errorf("HashToInt64() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestComputeBlockHashes(t *testing.T) {
	tests := []struct {
		name      string
		tokenIDs  []int
		blockSize int
		want      []int64
	}{
		{
			name:      "two blocks of size 2",
			tokenIDs:  []int{1, 2, 3, 4},
			blockSize: 2,
			want:      []int64{3817746824117602890, -4216701448867210342},
		},
		{
			name:      "two blocks of size 4",
			tokenIDs:  []int{10, 20, 30, 40, 50, 60, 70, 80},
			blockSize: 4,
			want:      []int64{2363863779256192285, 4877014895348775807},
		},
		{
			name:      "trailing tokens ignored",
			tokenIDs:  []int{1, 2, 3},
			blockSize: 2,
			want:      []int64{3817746824117602890},
		},
		{
			name:      "empty tokens",
			tokenIDs:  []int{},
			blockSize: 2,
			want:      nil,
		},
		{
			name:      "fewer tokens than block size",
			tokenIDs:  []int{1},
			blockSize: 4,
			want:      nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ComputeBlockHashes(tt.tokenIDs, tt.blockSize)
			if err != nil {
				t.Fatalf("ComputeBlockHashes() error = %v", err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("ComputeBlockHashes() returned %d hashes, want %d", len(got), len(tt.want))
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("hash[%d] = %d, want %d", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestComputeBlockHashes_InvalidBlockSize(t *testing.T) {
	_, err := ComputeBlockHashes([]int{1, 2}, 0)
	if err == nil {
		t.Error("expected error for block size 0")
	}

	_, err = ComputeBlockHashes([]int{1, 2}, -1)
	if err == nil {
		t.Error("expected error for negative block size")
	}
}
