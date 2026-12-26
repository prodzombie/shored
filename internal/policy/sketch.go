package policy

import (
	"hash/maphash"
	"math/bits"
)

type sketch struct {
	seed    maphash.Seed
	rows    [4][]uint8
	samples int
	window  int
}

func newSketch(capacity int) sketch {
	size := min(capacity, 1<<20)
	width := 1 << bits.Len(uint(max(size, 256)-1))
	s := sketch{seed: maphash.MakeSeed(), window: max(64, 10*size)}
	for i := range s.rows {
		s.rows[i] = make([]uint8, width)
	}
	return s
}

func (s *sketch) record(key string) {
	h := maphash.String(s.seed, key)
	for _, row := range s.rows {
		i := h & uint64(len(row)-1)
		if row[i] < 255 {
			row[i]++
		}
		h = bits.RotateLeft64(h, 16)
	}
	s.samples++
	if s.samples == s.window {
		for _, row := range s.rows {
			for i := range row {
				row[i] >>= 1
			}
		}
		s.samples /= 2
	}
}

func (s *sketch) estimate(key string) uint8 {
	h := maphash.String(s.seed, key)
	count := uint8(255)
	for _, row := range s.rows {
		count = min(count, row[h&uint64(len(row)-1)])
		h = bits.RotateLeft64(h, 16)
	}
	return count
}
