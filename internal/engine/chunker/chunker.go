// Package chunker is pure offset arithmetic: file -> segments -> aligned
// Telegram part requests. No I/O.
package chunker

import "fmt"

// Segment is one stored document: its index, where it starts in the file
// and how long it is.
type Segment struct {
	Index  int
	Offset int64 // in the file
	Length int64
}

// Span is a piece of a read that falls inside one segment.
type Span struct {
	Index  int
	Offset int64 // in the segment
	Length int64
}

// Split cuts a file of the given size into segments of at most segSize bytes.
// An empty file has no segments.
func Split(size, segSize int64) ([]Segment, error) {
	if size < 0 || segSize <= 0 {
		return nil, fmt.Errorf("chunker: invalid size %d or segment size %d", size, segSize)
	}
	var segs []Segment
	for off := int64(0); off < size; off += segSize {
		segs = append(segs, Segment{Index: len(segs), Offset: off, Length: min(segSize, size-off)})
	}
	return segs, nil
}

// Map turns a file read (off, length) into per-segment spans. The read is
// clamped to the file size, like read(2): past EOF it returns no spans.
func Map(size, segSize, off, length int64) ([]Span, error) {
	if size < 0 || segSize <= 0 || off < 0 || length < 0 {
		return nil, fmt.Errorf("chunker: invalid size %d, segment size %d, offset %d or length %d", size, segSize, off, length)
	}
	end := min(off+length, size)
	var spans []Span
	for pos := off; pos < end; {
		in := pos % segSize
		n := min(segSize-in, end-pos)
		spans = append(spans, Span{Index: int(pos / segSize), Offset: in, Length: n})
		pos += n
	}
	return spans, nil
}
