package main

import "sync"

type KeffCounter struct {
	mu      sync.Mutex
	counts  map[int64]uint64
	sumN    uint64
	sumNSq  uint64
	metrics *WorkerMetrics
}

func NewKeffCounter(metrics *WorkerMetrics) *KeffCounter {
	return &KeffCounter{
		counts:  make(map[int64]uint64),
		metrics: metrics,
	}
}

func (k *KeffCounter) Observe(lotIDs []int64) {
	if len(lotIDs) == 0 {
		return
	}

	k.mu.Lock()
	defer k.mu.Unlock()

	var deltaSumN float64
	var deltaSumNSq float64

	for _, id := range lotIDs {
		prev := k.counts[id]
		k.counts[id] = prev + 1

		delta := 2*prev + 1

		k.sumN++
		k.sumNSq += delta

		deltaSumN += 1.0
		deltaSumNSq += float64(delta)
	}

	k.metrics.KeffSumN.Add(deltaSumN)
	k.metrics.KeffSumNSq.Add(deltaSumNSq)
	k.metrics.KeffDistinctKey.Set(float64(len(k.counts)))
}

func (k *KeffCounter) Snapshot() (sumN uint64, sumNSq uint64, distinct int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.sumN, k.sumNSq, len(k.counts)
}
