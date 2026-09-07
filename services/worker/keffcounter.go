package main

import "sync"

// KeffCounter накапливает Sigma n_j и Sigma n_j^2 по частотам обновления строк,
// где n_j — число закоммиченных обновлений строки j.
//
// ОГРАНИЧЕНИЕ, важное для интерпретации: Sigma n_j^2 НЕ аддитивна между подами.
// При R подах с равным делением трафика n_j^(p) ~ n_j/R, поэтому
// sum по подам Sigma (n_j/R)^2 = (1/R) * Sigma n_j^2, а числитель не меняется,
// и агрегат по подам даёт R * K_eff. При этом каждое масштабирование KEDA
// обрывает серию счётчика вместе с подом.
//
// Следствие: этот канал валиден только при R = 1, то есть в Ф1.
// Канонический источник K_eff при R > 1 — lots.bid_count, см. analysis/keff_tracker.py.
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

// Observe вызывается ТОЛЬКО для закоммиченных транзакций.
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

		// (prev+1)^2 - prev^2 = 2*prev + 1 — точное приращение Sigma n_j^2,
		// счётчик остаётся монотонным, как требует Prometheus Counter.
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

// Snapshot возвращает сырые счётчики этого пода. Оценка K_eff по ним
// намеренно не считается здесь: наивное (Sigma n)^2 / Sigma n^2 смещено вниз
// на конечной выборке, поправка живёт в analysis/keff_tracker.py.
func (k *KeffCounter) Snapshot() (sumN uint64, sumNSq uint64, distinct int) {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.sumN, k.sumNSq, len(k.counts)
}
