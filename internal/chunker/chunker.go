// Package chunker splits a byte stream into content-defined chunks using
// FastCDC (Xia et al., USENIX ATC 2016).
//
// A gear rolling hash is updated one byte at a time, and a chunk boundary is
// declared where the hash matches a mask. Because the hash only depends on the
// last 64 bytes, boundaries follow the content: inserting or deleting bytes
// only moves the boundaries near the edit, so most chunks are unchanged and
// dedup against earlier snapshots.
//
// Normalized chunking uses two masks. Below the normal size a stricter mask
// (more bits, fewer matches) makes small chunks rare; above it a looser mask
// (fewer bits) makes large chunks rare. Together they pull chunk sizes towards
// the target instead of the long exponential tail of plain CDC.
//
// Boundaries are part of the on-disk format: a change to the gear table, the
// masks or the normal-size rule changes every chunk ID and breaks dedup with
// existing snapshots. TestGolden pins them.
package chunker

import (
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
)

// Default chunk sizes (DESIGN.md §5).
const (
	DefaultMin = 16 << 10
	DefaultAvg = 64 << 10
	DefaultMax = 256 << 10
)

// Limits on Params.
const (
	// MinSizeLimit is the smallest allowed Params.Min. The hash is warmed up
	// over the 64 bytes before Min, so every boundary decision sees a full
	// window and depends only on content, not on where the chunk started.
	MinSizeLimit = 64
	// MaxSizeLimit is the largest allowed Params.Max.
	MaxSizeLimit = 64 << 20
)

// windowSize is the number of bytes that influence the gear hash: each byte is
// shifted out of the 64-bit hash after 64 more bytes.
const windowSize = 64

// minBufSize is the smallest read buffer. Bigger buffers mean fewer reads and
// fewer compactions.
const minBufSize = 1 << 20

// Params sets the chunk size bounds in bytes.
//
// Every chunk is at least Min and at most Max bytes, except the final chunk of
// a stream, which may be shorter than Min. Avg is the target mean chunk size
// on random data.
type Params struct {
	Min, Avg, Max int
}

// DefaultParams returns the default 16 KiB / 64 KiB / 256 KiB parameters.
func DefaultParams() Params {
	return Params{Min: DefaultMin, Avg: DefaultAvg, Max: DefaultMax}
}

// Validate checks that p can be used to chunk.
func (p Params) Validate() error {
	switch {
	case p.Min < MinSizeLimit:
		return fmt.Errorf("chunker: min size %d is below %d", p.Min, MinSizeLimit)
	case p.Avg <= p.Min:
		return fmt.Errorf("chunker: avg size %d must be greater than min size %d", p.Avg, p.Min)
	case p.Max <= p.Avg:
		return fmt.Errorf("chunker: max size %d must be greater than avg size %d", p.Max, p.Avg)
	case p.Max > MaxSizeLimit:
		return fmt.Errorf("chunker: max size %d is above %d", p.Max, MaxSizeLimit)
	}
	return nil
}

// Chunk is one piece of the input stream.
type Chunk struct {
	// Offset is the position of the chunk's first byte in the stream.
	Offset int64
	// Data holds the chunk's bytes. It aliases the Chunker's internal buffer
	// and is only valid until the next call to Next or Reset. Copy it to keep
	// it.
	Data []byte
}

// Chunker reads a stream and returns it as content-defined chunks.
// A Chunker is not safe for concurrent use.
type Chunker struct {
	r      io.Reader
	params Params
	normal int    // chunk length at which the mask switches from strict to loose
	maskS  uint64 // strict mask, used for lengths up to normal
	maskL  uint64 // loose mask, used for lengths above normal

	buf        []byte
	start, end int   // unconsumed bytes are buf[start:end]
	offset     int64 // stream offset of buf[start]
	eof        bool  // r has returned io.EOF
	err        error // sticky read error
}

// New returns a Chunker that reads from r.
func New(r io.Reader, p Params) (*Chunker, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	b := bits.Len(uint(p.Avg)) - 1 // floor(log2(Avg))
	return &Chunker{
		r:      r,
		params: p,
		normal: normalSize(p, b),
		maskS:  topBits(b + 2),
		maskL:  topBits(b - 2),
		buf:    make([]byte, max(4*p.Max, minBufSize)),
	}, nil
}

// Reset makes c read from r as a new stream, starting at offset 0. It reuses
// c's buffer, so one Chunker can process many files without reallocating.
func (c *Chunker) Reset(r io.Reader) {
	c.r = r
	c.start, c.end = 0, 0
	c.offset = 0
	c.eof = false
	c.err = nil
}

// Params returns the parameters c was created with.
func (c *Chunker) Params() Params { return c.params }

// Next returns the next chunk. At the end of the stream it returns io.EOF.
// An empty stream returns io.EOF straight away and produces no chunks.
//
// If the underlying reader fails, Next returns that error, and keeps
// returning it on later calls.
func (c *Chunker) Next() (Chunk, error) {
	if c.err != nil {
		return Chunk{}, c.err
	}
	if c.end-c.start < c.params.Max && !c.eof {
		c.fill()
		if c.err != nil {
			return Chunk{}, c.err
		}
	}
	if c.start == c.end {
		return Chunk{}, io.EOF
	}
	n := c.cut(c.buf[c.start:c.end])
	ch := Chunk{Offset: c.offset, Data: c.buf[c.start : c.start+n : c.start+n]}
	c.start += n
	c.offset += int64(n)
	return ch, nil
}

// fill moves the unconsumed bytes to the front of the buffer and reads until
// the buffer is full, the stream ends, or the reader fails.
func (c *Chunker) fill() {
	if c.start > 0 {
		c.end = copy(c.buf, c.buf[c.start:c.end])
		c.start = 0
	}
	empty := 0
	for c.end < len(c.buf) {
		n, err := c.r.Read(c.buf[c.end:])
		c.end += n
		if errors.Is(err, io.EOF) {
			c.eof = true
			return
		}
		if err != nil {
			c.err = fmt.Errorf("chunker: read at offset %d: %w", c.offset+int64(c.end), err)
			return
		}
		if n == 0 {
			if empty++; empty >= 100 {
				c.err = fmt.Errorf("chunker: %w", io.ErrNoProgress)
				return
			}
		} else {
			empty = 0
		}
	}
}

// cut returns the length of the next chunk at the start of data.
//
// data holds at least Max bytes unless the stream has ended, so a boundary
// found here is the same one that would be found with more data available.
func (c *Chunker) cut(data []byte) int {
	p := c.params
	n := len(data)
	if n <= p.Min {
		return n
	}
	if n > p.Max {
		n = p.Max
	}
	data = data[:n]
	normal := min(c.normal, n)

	// Warm the hash over the 63 bytes before the first candidate, so the first
	// test at length Min already sees a full 64-byte window.
	var fp uint64
	i := p.Min - windowSize
	for ; i < p.Min-1; i++ {
		fp = fp<<1 + gear[data[i]]
	}
	// A match after byte i cuts the chunk at length i+1.
	for ; i < normal; i++ {
		fp = fp<<1 + gear[data[i]]
		if fp&c.maskS == 0 {
			return i + 1
		}
	}
	for ; i < n; i++ {
		fp = fp<<1 + gear[data[i]]
		if fp&c.maskL == 0 {
			return i + 1
		}
	}
	return n
}

// topBits returns a mask of the k most significant bits. The top bits of a
// gear hash depend on the whole 64-byte window, while the low bits only depend
// on the last few bytes, so the masks use the top bits.
func topBits(k int) uint64 {
	return ^uint64(0) << (64 - k)
}

// normalSize returns the chunk length at which the strict mask (probability
// 2^-(b+2) of a match per byte) gives way to the loose one (2^-(b-2)), chosen
// so the expected chunk size on random data is p.Avg.
//
// FastCDC switches masks at Avg, but because no chunk is cut below Min the
// mean then lands well above Avg (about 73 KiB for 16/64/256 KiB). Treating
// matches as a Poisson process with rate s = 2^-(b+2) up to the switch point
// and l = 2^-(b-2) after it, the expected length with the switch at Min+d is
//
//	Min + (1 - e^(-s·d))/s + e^(-s·d)/l
//
// Setting that equal to Avg and solving gives d below. The Max cut-off is
// ignored: reaching it has probability around e^-12 with the defaults.
//
// For the defaults the result is pinned by TestNormalSize so that a change in
// floating-point behaviour can't silently move every boundary.
func normalSize(p Params, b int) int {
	S := math.Ldexp(1, b+2) // 1/s, the mean gap between strict matches
	L := math.Ldexp(1, b-2) // 1/l, the mean gap between loose matches
	x := (S - float64(p.Avg-p.Min)) / (S - L)
	if x >= 1 {
		// Avg-Min is less than the loose mask's mean gap: switch straight away.
		return p.Min
	}
	d := int(math.Round(-S * math.Log(x)))
	return min(p.Min+d, p.Max)
}
