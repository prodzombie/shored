package shored

import (
	"container/heap"
	"container/list"
	"hash/maphash"
	"math/bits"
	"time"
)

// A bounded table keeps one node per resident, most recently used first.
// The table lock protects both the entries and this index.
type policy struct {
	capacity int
	order    list.List
	index    map[string]*resident
	expiry   deadlines
	freq     sketch
}

func newPolicy(capacity int) *policy {
	return &policy{capacity: capacity, index: make(map[string]*resident), freq: newSketch(capacity)}
}

// An expired entry always gives way. Otherwise TinyLFU compares the
// incoming key to the least recently used resident. Ties keep the resident.
func (p *policy) admit(key string, now time.Time, force bool) (victim *resident, ok bool) {
	if p.order.Len() < p.capacity || p.index[key] != nil {
		return nil, true
	}
	if oldest := p.expiry[0]; oldest.deadline.Before(now) {
		return oldest, true
	}
	victim = p.order.Back().Value.(*resident)
	return victim, force || p.freq.estimate(key) > p.freq.estimate(victim.key)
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

func (p *policy) touch(key string) {
	if r := p.index[key]; r != nil {
		p.order.MoveToFront(r.node)
	}
}

func (p *policy) store(key string, deadline time.Time) {
	if r := p.index[key]; r != nil {
		p.order.MoveToFront(r.node)
		p.reschedule(key, deadline)
		return
	}
	r := &resident{key: key, deadline: deadline}
	r.node = p.order.PushFront(r)
	p.index[key] = r
	heap.Push(&p.expiry, r)
}

func (p *policy) reschedule(key string, deadline time.Time) {
	r := p.index[key]
	r.deadline = deadline
	heap.Fix(&p.expiry, r.pos)
}

func (p *policy) remove(key string) {
	if r := p.index[key]; r != nil {
		p.order.Remove(r.node)
		heap.Remove(&p.expiry, r.pos)
		delete(p.index, key)
	}
}

// Each resident has one position in both orders. Updating a deadline in
// place keeps the heap bounded even if the same key is written repeatedly.
type resident struct {
	key      string
	node     *list.Element
	deadline time.Time
	pos      int
}

type deadlines []*resident

func (d deadlines) Len() int           { return len(d) }
func (d deadlines) Less(i, j int) bool { return d[i].deadline.Before(d[j].deadline) }
func (d deadlines) Swap(i, j int) {
	d[i], d[j] = d[j], d[i]
	d[i].pos, d[j].pos = i, j
}
func (d *deadlines) Push(x any) {
	r := x.(*resident)
	r.pos = len(*d)
	*d = append(*d, r)
}
func (d *deadlines) Pop() any {
	last := len(*d) - 1
	r := (*d)[last]
	(*d)[last] = nil
	*d = (*d)[:last]
	return r
}
