package chunker

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/iotest"
)

// randBytes returns n deterministic pseudo-random bytes (SplitMix64), so test
// data and the golden values below don't depend on math/rand.
func randBytes(seed uint64, n int) []byte {
	b := make([]byte, n+7)
	s := seed
	for i := 0; i < n; i += 8 {
		s += 0x9e3779b97f4a7c15
		z := s
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		binary.LittleEndian.PutUint64(b[i:], z^(z>>31))
	}
	return b[:n]
}

// chunkAll chunks r and returns copies of every chunk, checking offsets.
func chunkAll(t testing.TB, r io.Reader, p Params) [][]byte {
	t.Helper()
	c, err := New(r, p)
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	var off int64
	for {
		ch, err := c.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if ch.Offset != off {
			t.Fatalf("chunk %d: offset %d, want %d", len(out), ch.Offset, off)
		}
		off += int64(len(ch.Data))
		out = append(out, bytes.Clone(ch.Data))
	}
}

func lengths(chunks [][]byte) []int {
	ls := make([]int, len(chunks))
	for i, c := range chunks {
		ls[i] = len(c)
	}
	return ls
}

// checkChunks verifies that chunks reassemble to data and respect p's bounds.
func checkChunks(t testing.TB, data []byte, chunks [][]byte, p Params) {
	t.Helper()
	if got := bytes.Join(chunks, nil); !bytes.Equal(got, data) {
		t.Fatalf("concatenated chunks (%d bytes) differ from input (%d bytes)", len(got), len(data))
	}
	for i, c := range chunks {
		final := i == len(chunks)-1
		if len(c) == 0 {
			t.Fatalf("chunk %d is empty", i)
		}
		if len(c) > p.Max || (!final && len(c) < p.Min) {
			t.Fatalf("chunk %d of %d has length %d, outside [%d, %d]", i, len(chunks), len(c), p.Min, p.Max)
		}
	}
}

func TestDeterministic(t *testing.T) {
	data := randBytes(1, 8<<20)
	p := DefaultParams()
	a := lengths(chunkAll(t, bytes.NewReader(data), p))
	b := lengths(chunkAll(t, bytes.NewReader(data), p))
	if fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatal("two runs over the same input gave different boundaries")
	}
	if len(a) < 2 {
		t.Fatalf("expected several chunks, got %d", len(a))
	}
}

// Boundaries must not depend on how the reader splits its data.
func TestReaderIndependence(t *testing.T) {
	data := randBytes(2, 3<<20)
	p := DefaultParams()
	want := fmt.Sprint(lengths(chunkAll(t, bytes.NewReader(data), p)))
	readers := map[string]func() io.Reader{
		"one byte":    func() io.Reader { return iotest.OneByteReader(bytes.NewReader(data)) },
		"half":        func() io.Reader { return iotest.HalfReader(bytes.NewReader(data)) },
		"data at EOF": func() io.Reader { return iotest.DataErrReader(bytes.NewReader(data)) },
	}
	for name, r := range readers {
		t.Run(name, func(t *testing.T) {
			if got := fmt.Sprint(lengths(chunkAll(t, r(), p))); got != want {
				t.Fatal("boundaries differ from a plain bytes.Reader")
			}
		})
	}
}

// Inserting one byte in the middle of a 10 MB buffer changes at most 2 chunks.
func TestInsertOneByte(t *testing.T) {
	data := randBytes(3, 10<<20)
	p := DefaultParams()
	before := chunkAll(t, bytes.NewReader(data), p)

	for _, at := range []int{len(data) / 2, len(data)/3 + 12345, len(data) - 100_000} {
		edited := make([]byte, 0, len(data)+1)
		edited = append(edited, data[:at]...)
		edited = append(edited, 0xA5)
		edited = append(edited, data[at:]...)
		after := chunkAll(t, bytes.NewReader(edited), p)
		checkChunks(t, edited, after, p)

		old := make(map[[32]byte]bool, len(before))
		for _, c := range before {
			old[sha256.Sum256(c)] = true
		}
		changed := 0
		for _, c := range after {
			if !old[sha256.Sum256(c)] {
				changed++
			}
		}
		if changed > 2 {
			t.Errorf("insert at %d: %d new chunks, want <= 2", at, changed)
		}
	}
}

// Deleting bytes and appending data should also leave the other chunks alone.
func TestDeleteAndAppend(t *testing.T) {
	data := randBytes(4, 10<<20)
	p := DefaultParams()
	before := chunkAll(t, bytes.NewReader(data), p)
	old := make(map[[32]byte]bool, len(before))
	for _, c := range before {
		old[sha256.Sum256(c)] = true
	}
	countNew := func(chunks [][]byte) int {
		n := 0
		for _, c := range chunks {
			if !old[sha256.Sum256(c)] {
				n++
			}
		}
		return n
	}

	deleted := append(bytes.Clone(data[:5<<20]), data[5<<20+1000:]...)
	if n := countNew(chunkAll(t, bytes.NewReader(deleted), p)); n > 2 {
		t.Errorf("deleting 1000 bytes: %d new chunks, want <= 2", n)
	}
	appended := append(bytes.Clone(data), randBytes(5, 1<<20)...)
	// The old final chunk ends early, so it changes, plus the new data.
	maxNew := 1 + (1<<20)/p.Min + 1
	if n := countNew(chunkAll(t, bytes.NewReader(appended), p)); n > maxNew {
		t.Errorf("appending 1 MiB: %d new chunks, want <= %d", n, maxNew)
	}
}

func TestSizeDistribution(t *testing.T) {
	// The defaults plus the average sizes the benchmark sweeps (DESIGN.md §5).
	for _, avg := range []int{16 << 10, 32 << 10, 64 << 10, 128 << 10} {
		p := Params{Min: avg / 4, Avg: avg, Max: avg * 4}
		t.Run(fmt.Sprintf("avg=%dKiB", avg>>10), func(t *testing.T) {
			data := randBytes(uint64(avg), 600*avg) // ~600 chunks
			chunks := chunkAll(t, bytes.NewReader(data), p)
			checkChunks(t, data, chunks, p)

			// Leave out the final chunk, which is cut by the end of the stream.
			body := chunks[:len(chunks)-1]
			var sum int
			for _, c := range body {
				sum += len(c)
			}
			mean := float64(sum) / float64(len(body))
			dev := (mean - float64(avg)) / float64(avg)
			t.Logf("%d chunks, mean %.0f bytes (%+.1f%% from avg)", len(body), mean, 100*dev)
			if dev < -0.15 || dev > 0.15 {
				t.Errorf("mean chunk size %.0f is %+.1f%% from avg %d, want within ±15%%", mean, 100*dev, avg)
			}
		})
	}
}

func TestEdgeSizes(t *testing.T) {
	p := Params{Min: 256, Avg: 1024, Max: 4096}
	for _, n := range []int{0, 1, 63, 64, 255, 256, 257, 1024, 4095, 4096, 4097, 8192, 8193, 100_000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			data := randBytes(uint64(n), n)
			chunks := chunkAll(t, bytes.NewReader(data), p)
			if n == 0 && len(chunks) != 0 {
				t.Fatalf("empty input gave %d chunks", len(chunks))
			}
			checkChunks(t, data, chunks, p)
		})
	}
}

// Input with no boundaries at all, like a file of zeros, is cut at Max.
func TestConstantInput(t *testing.T) {
	p := DefaultParams()
	data := make([]byte, 10*p.Max+123)
	chunks := chunkAll(t, bytes.NewReader(data), p)
	checkChunks(t, data, chunks, p)
	for i, c := range chunks[:len(chunks)-1] {
		if len(c) != p.Max {
			t.Fatalf("chunk %d: length %d, want %d", i, len(c), p.Max)
		}
	}
}

func TestReset(t *testing.T) {
	a, b := randBytes(6, 2<<20), randBytes(7, 1<<20)
	p := DefaultParams()
	c, err := New(bytes.NewReader(a), p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Next(); err != nil { // leave a partially consumed
		t.Fatal(err)
	}
	c.Reset(bytes.NewReader(b))
	var got []int
	for {
		ch, err := c.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, len(ch.Data))
	}
	if want := lengths(chunkAll(t, bytes.NewReader(b), p)); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("after Reset: lengths %v, want %v", got, want)
	}
}

func TestReadError(t *testing.T) {
	boom := errors.New("boom")
	data := randBytes(8, 1<<20)
	r := io.MultiReader(bytes.NewReader(data), iotest.ErrReader(boom))
	c, err := New(r, DefaultParams())
	if err != nil {
		t.Fatal(err)
	}
	for {
		_, err := c.Next()
		if err == nil {
			continue
		}
		if !errors.Is(err, boom) {
			t.Fatalf("got %v, want %v", err, boom)
		}
		break
	}
	if _, err := c.Next(); !errors.Is(err, boom) {
		t.Fatalf("error not sticky: got %v", err)
	}
}

type zeroReader struct{}

func (zeroReader) Read([]byte) (int, error) { return 0, nil }

func TestNoProgress(t *testing.T) {
	c, err := New(zeroReader{}, DefaultParams())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Next(); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("got %v, want io.ErrNoProgress", err)
	}
}

func TestValidate(t *testing.T) {
	bad := []Params{
		{},
		{Min: 32, Avg: 1024, Max: 4096},
		{Min: 1024, Avg: 1024, Max: 4096},
		{Min: 256, Avg: 4096, Max: 4096},
		{Min: 256, Avg: 1024, Max: MaxSizeLimit + 1},
	}
	for _, p := range bad {
		if _, err := New(bytes.NewReader(nil), p); err == nil {
			t.Errorf("New(%+v) succeeded, want error", p)
		}
	}
	if err := DefaultParams().Validate(); err != nil {
		t.Errorf("defaults invalid: %v", err)
	}
}

// The default normal size is part of the chunk format. If this fails because
// of a floating-point difference, pin the value instead of computing it.
func TestNormalSize(t *testing.T) {
	c, err := New(bytes.NewReader(nil), DefaultParams())
	if err != nil {
		t.Fatal(err)
	}
	if c.normal != goldenNormal {
		t.Fatalf("default normal size %d, want %d", c.normal, goldenNormal)
	}
}

// TestGolden pins the boundaries for a fixed input. If it fails, chunk IDs
// have changed and new backups will not dedup against old ones. Only update
// the value if that is intended.
func TestGolden(t *testing.T) {
	data := randBytes(42, 16<<20)
	h := sha256.New()
	for _, n := range lengths(chunkAll(t, bytes.NewReader(data), DefaultParams())) {
		binary.Write(h, binary.LittleEndian, uint32(n))
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != goldenBoundaries {
		t.Fatalf("boundary digest %s, want %s", got, goldenBoundaries)
	}
	if got := fmt.Sprintf("%016x %016x", gear[0], gear[255]); got != goldenGear {
		t.Fatalf("gear table changed: %s, want %s", got, goldenGear)
	}
}

const (
	goldenNormal     = 53897
	goldenBoundaries = "5bfc5c9ee7223d5ada6dc84c42cc9c605215b0c24959edb47eec5e23fdd84ae6"
	goldenGear       = "faf4353c41e80ff1 864e9ce7ede74305"
)

// FuzzChunker checks that any input reassembles exactly and respects the size
// bounds, with small parameters so short fuzz inputs produce several chunks.
func FuzzChunker(f *testing.F) {
	f.Add([]byte{}, uint8(0))
	f.Add([]byte("hello, vaultline"), uint8(1))
	f.Add(randBytes(9, 5000), uint8(2))
	f.Add(make([]byte, 3000), uint8(3))
	f.Fuzz(func(t *testing.T, data []byte, split uint8) {
		p := Params{Min: 64, Avg: 256, Max: 1024}
		var r io.Reader = bytes.NewReader(data)
		switch split % 3 { // vary how reads are split
		case 1:
			r = iotest.OneByteReader(r)
		case 2:
			r = iotest.HalfReader(r)
		}
		chunks := chunkAll(t, r, p)
		checkChunks(t, data, chunks, p)
		if want := lengths(chunkAll(t, bytes.NewReader(data), p)); fmt.Sprint(lengths(chunks)) != fmt.Sprint(want) {
			t.Fatal("boundaries depend on how the reader splits data")
		}
	})
}

func BenchmarkChunker(b *testing.B) {
	data := randBytes(10, 64<<20)
	c, err := New(bytes.NewReader(data), DefaultParams())
	if err != nil {
		b.Fatal(err)
	}
	r := bytes.NewReader(data)
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for b.Loop() {
		r.Reset(data)
		c.Reset(r)
		for {
			if _, err := c.Next(); err == io.EOF {
				break
			} else if err != nil {
				b.Fatal(err)
			}
		}
	}
}
