package shored

import (
	"container/list"
	"hash/maphash"
	"math/bits"
)

// A bounded table keeps one node per resident, most recently used first.
// The table lock protects both the entries and this index.
type policy struct {
	capacity int
	order    list.List
	index    map[string]*list.Element
	freq     sketch
}

func newPolicy(capacity int) *policy {
	return &policy{capacity: capacity, index: make(map[string]*list.Element), freq: newSketch(capacity)}
}

// TinyLFU compares the request frequencies of an incoming key and the
// least recently used resident. Ties keep the resident.
func (p *policy) admit(key string) bool {
	if p.order.Len() < p.capacity || p.index[key] != nil {
		return true
	}
	victim := p.order.Back().Value.(string)
	return p.freq.estimate(key) > p.freq.estimate(victim)
}

// Four rows of saturating counters estimate request counts even for
// non-resident keys. A collision in one row cannot inflate the minimum
// unless the other rows also overestimate the frequency.
type sketch struct {
	seed    maphash.Seed
	rows    [4][]uint8
	samples int
	window  int
}

func newSketch(capacity int) sketch {
	// Round up to a power of two, limiting the sketch to 4 MiB.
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

func (p *policy) touch(key string) bool {
	node := p.index[key]
	if node == nil {
		return false
	}
	p.order.MoveToFront(node)
	return true
}

func (p *policy) remove(key string) {
	if node := p.index[key]; node != nil {
		p.order.Remove(node)
		delete(p.index, key)
	}
}
