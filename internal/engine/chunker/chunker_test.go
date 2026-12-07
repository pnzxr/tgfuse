package chunker

import (
	"reflect"
	"testing"

	"github.com/pnzxr/tgfuse/internal/config"
)

func TestSplit(t *testing.T) {
	const S = 100
	tests := []struct {
		name string
		size int64
		want []Segment
	}{
		{"empty file", 0, nil},
		{"1 byte", 1, []Segment{{0, 0, 1}}},
		{"exact multiple", 300, []Segment{{0, 0, 100}, {1, 100, 100}, {2, 200, 100}}},
		{"short last segment", 250, []Segment{{0, 0, 100}, {1, 100, 100}, {2, 200, 50}}},
		{"one over a boundary", 101, []Segment{{0, 0, 100}, {1, 100, 1}}},
		{"one under a boundary", 99, []Segment{{0, 0, 99}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Split(tc.size, S)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %+v want %+v", got, tc.want)
			}
		})
	}
}

func TestSplitDefaultSegmentSize(t *testing.T) {
	got, err := Split(config.DefaultSegmentSize+1, config.DefaultSegmentSize)
	if err != nil || len(got) != 2 || got[1].Length != 1 {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestMap(t *testing.T) {
	const S = 100
	tests := []struct {
		name   string
		size   int64
		off, n int64
		want   []Span
	}{
		{"empty file", 0, 0, 10, nil},
		{"zero length", 250, 10, 0, nil},
		{"offset at EOF", 250, 250, 10, nil},
		{"offset past EOF", 250, 900, 10, nil},
		{"1 byte file", 1, 0, 4096, []Span{{0, 0, 1}}},
		{"tiny read", 250, 5, 1, []Span{{0, 5, 1}}},
		{"tiny read last byte of segment", 250, 99, 1, []Span{{0, 99, 1}}},
		{"tiny read first byte of next segment", 250, 100, 1, []Span{{1, 0, 1}}},
		{"within one segment", 300, 120, 30, []Span{{1, 20, 30}}},
		{"exact segment", 300, 100, 100, []Span{{1, 0, 100}}},
		{"two segments", 300, 90, 20, []Span{{0, 90, 10}, {1, 0, 10}}},
		{"spans 3 segments", 300, 50, 200, []Span{{0, 50, 50}, {1, 0, 100}, {2, 0, 50}}},
		{"whole exact-multiple file", 300, 0, 300, []Span{{0, 0, 100}, {1, 0, 100}, {2, 0, 100}}},
		{"clamped to EOF in short last segment", 250, 190, 500, []Span{{1, 90, 10}, {2, 0, 50}}},
		{"unaligned offset and length", 1000, 4321 % 1000, 417, []Span{{3, 21, 79}, {4, 0, 100}, {5, 0, 100}, {6, 0, 100}, {7, 0, 38}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Map(tc.size, S, tc.off, tc.n)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %+v want %+v", got, tc.want)
			}
		})
	}
}

// Whatever the inputs, spans must tile the clamped range exactly.
func TestMapTilesRange(t *testing.T) {
	const S = 64
	for size := int64(0); size <= 200; size += 7 {
		for off := int64(0); off <= size+5; off += 5 {
			for n := int64(0); n <= 220; n += 9 {
				spans, err := Map(size, S, off, n)
				if err != nil {
					t.Fatal(err)
				}
				want := min(n, max(size-off, 0))
				var total int64
				for i, sp := range spans {
					if sp.Length <= 0 || sp.Offset < 0 || sp.Offset+sp.Length > S {
						t.Fatalf("bad span %+v", sp)
					}
					if i > 0 && sp.Offset != 0 {
						t.Fatalf("span %d not at segment start: %+v", i, sp)
					}
					if abs := int64(sp.Index)*S + sp.Offset; abs != off+total {
						t.Fatalf("size=%d off=%d n=%d: span %+v starts at %d, want %d", size, off, n, sp, abs, off+total)
					}
					total += sp.Length
				}
				if total != want {
					t.Fatalf("size=%d off=%d n=%d: covered %d want %d", size, off, n, total, want)
				}
			}
		}
	}
}

func TestInvalidArgs(t *testing.T) {
	if _, err := Split(-1, 100); err == nil {
		t.Error("Split negative size: want error")
	}
	if _, err := Split(10, 0); err == nil {
		t.Error("Split zero segment size: want error")
	}
	if _, err := Map(10, 0, 0, 1); err == nil {
		t.Error("Map zero segment size: want error")
	}
	if _, err := Map(10, 100, -1, 1); err == nil {
		t.Error("Map negative offset: want error")
	}
	if _, err := Map(10, 100, 0, -1); err == nil {
		t.Error("Map negative length: want error")
	}
}
