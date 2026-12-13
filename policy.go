package shored

import "container/list"

// A bounded table keeps one node per resident, most recently used first.
// The table lock protects both the entries and this index.
type policy struct {
	capacity int
	order    list.List
	index    map[string]*list.Element
}

func newPolicy(capacity int) *policy {
	return &policy{capacity: capacity, index: make(map[string]*list.Element)}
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
