package main

import "sync"

// SeqDeduplicator — кольцевой фильтр повторов по payload.seq.
type SeqDeduplicator struct {
	mu       sync.Mutex
	capacity int
	seen     map[uint64]struct{}
	ring     []uint64
	cursor   int
	metrics  *WorkerMetrics
}

func NewSeqDeduplicator(capacity int, metrics *WorkerMetrics) *SeqDeduplicator {
	if capacity <= 0 {
		capacity = 1
	}
	return &SeqDeduplicator{
		capacity: capacity,
		seen:     make(map[uint64]struct{}, capacity),
		ring:     make([]uint64, capacity),
		metrics:  metrics,
	}
}

// CheckAndMark возвращает true, если seq уже встречался в окне ёмкости.
func (d *SeqDeduplicator) CheckAndMark(seq uint64) bool {
	if seq == 0 {
		return false
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.seen[seq]; exists {
		d.metrics.DuplicateTotal.Inc()
		return true
	}

	oldSeq := d.ring[d.cursor]
	if oldSeq != 0 {
		delete(d.seen, oldSeq)
	}

	d.ring[d.cursor] = seq
	d.seen[seq] = struct{}{}
	d.cursor = (d.cursor + 1) % d.capacity

	return false
}
