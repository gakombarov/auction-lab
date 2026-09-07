package main

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Бакеты длительностей: экспоненциальная сетка с шагом 1,4×, от 1 мс до ~3,2 с.
//
// Шаг определяет предельную относительную погрешность квантиля: 1 − 1/1,4 ≈ 29 %.
// Сетка с шагами 2–5× даёт 50–80 % и делает histogram_quantile непригодным
// для калибровки θ по хвостам. Средние (θ, b) считаются из _sum и от границ
// не зависят вовсе — см. CHANGES.md, раздел «Как считать θ и b».
func latencyBuckets() []float64 {
	return prometheus.ExponentialBuckets(0.001, 1.4, 25)
}

type WorkerMetrics struct {
	ArmConfigInfo *prometheus.GaugeVec

	BidsCommittedTotal prometheus.Counter
	BidsFailedTotal    *prometheus.CounterVec
	DeadlockTotal      prometheus.Counter
	DuplicateTotal     prometheus.Counter
	RowCountMismatch   *prometheus.CounterVec
	KafkaErrorsTotal   prometheus.Counter

	TResp prometheus.Histogram
	THold prometheus.Histogram
	TWait prometheus.Histogram
	BTrue prometheus.Histogram

	RebalanceDuration prometheus.Histogram

	KeffSumN        prometheus.Counter
	KeffSumNSq      prometheus.Counter
	KeffDistinctKey prometheus.Gauge
}

func NewWorkerMetrics() *WorkerMetrics {
	return &WorkerMetrics{
		ArmConfigInfo: promauto.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "worker_arm_config_info",
				Help: "Current experimental arm static configuration parameters",
			},
			[]string{"arm_id", "m", "k_eff", "theta", "c", "r_max", "commit_mode", "key_mode"},
		),

		BidsCommittedTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_bids_committed_total",
			Help: "Total successfully committed bid transactions",
		}),
		BidsFailedTotal: promauto.NewCounterVec(
			prometheus.CounterOpts{
				Name: "worker_bids_failed_total",
				Help: "Total failed bid transactions by reason",
			},
			[]string{"reason"},
		),
		DeadlockTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_deadlock_total",
			Help: "Total deadlocks encountered (SQLSTATE 40P01)",
		}),
		DuplicateTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_duplicate_total",
			Help: "Total duplicate payload sequence numbers dropped",
		}),
		// Ненулевое значение после Ф0 = баг генератора ключей, арм невалиден.
		// stage=lock  — SELECT ... FOR UPDATE вернул не m строк
		// stage=update — UPDATE затронул не m строк
		RowCountMismatch: promauto.NewCounterVec(
			prometheus.CounterOpts{
				Name: "worker_row_count_mismatch_total",
				Help: "Transactions where affected row count differed from nominal m (arm invalid if non-zero)",
			},
			[]string{"stage"},
		),
		KafkaErrorsTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_kafka_errors_total",
			Help: "Total errors reported by the Kafka consumer group",
		}),

		TResp: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_t_resp_seconds",
			Help:    "Transaction duration from BEGIN done to COMMIT done (T_resp)",
			Buckets: latencyBuckets(),
		}),
		THold: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_t_hold_seconds",
			Help:    "Row lock holding time from lock acquired to COMMIT done (T_hold)",
			Buckets: latencyBuckets(),
		}),
		TWait: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_t_wait_seconds",
			Help:    "Row lock acquisition wait time inside SELECT FOR UPDATE (T_wait)",
			Buckets: latencyBuckets(),
		}),
		// Распределение поштучных отношений. Для сверки с наблюдателем
		// использовать НЕ это, а rate(t_wait_sum)/rate(t_resp_sum):
		// наблюдатель оценивает E[T_wait]/E[T_resp], а не E[T_wait/T_resp].
		BTrue: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_b_true_ratio",
			Help:    "Per-transaction lock wait ratio T_wait/T_resp (distribution only; use _sum ratios for the point estimate)",
			Buckets: prometheus.LinearBuckets(0.0, 0.05, 21),
		}),

		RebalanceDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_rebalance_duration_seconds",
			Help:    "Duration of Kafka consumer group rebalances (must be zero inside a measurement window)",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0},
		}),

		// Sigma n_j и Sigma n_j^2 по частотам обновления строк.
		// ВНИМАНИЕ: Sigma n_j^2 НЕ аддитивна между подами. Валидно только при R=1.
		// Канонический источник K_eff при R>1 — lots.bid_count, см. analysis/keff_tracker.py.
		KeffSumN: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_keff_sum_n_total",
			Help: "Sum of committed lot row updates (Sigma n_j), additive across pods",
		}),
		KeffSumNSq: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_keff_sum_n_sq_total",
			Help: "Sum of squared per-lot update counts (Sigma n_j^2), NOT additive across pods, valid only at R=1",
		}),
		KeffDistinctKey: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "worker_keff_distinct_keys",
			Help: "Distinct lot ids touched by this pod (per-pod diagnostic only)",
		}),
	}
}

// PoolStatsCollector снимает pgxpool.Stat в момент скрейпа.
//
// Пул передаётся геттером, а не значением: HTTP-сервер поднимается до
// инициализации пула, чтобы /ready отдавал осмысленный 503 во время прогрева,
// а не connection refused.
type PoolStatsCollector struct {
	getPool func() *pgxpool.Pool

	maxConns          *prometheus.Desc
	totalConns        *prometheus.Desc
	idleConns         *prometheus.Desc
	acquiredConns     *prometheus.Desc
	constructingConns *prometheus.Desc

	newConns         *prometheus.Desc
	lifetimeDestroy  *prometheus.Desc
	idleDestroy      *prometheus.Desc
	acquireCount     *prometheus.Desc
	acquireDuration  *prometheus.Desc
	canceledAcquire  *prometheus.Desc
	emptyAcquire     *prometheus.Desc
	emptyAcquireWait *prometheus.Desc
}

func NewPoolStatsCollector(getPool func() *pgxpool.Pool) *PoolStatsCollector {
	d := func(name, help string) *prometheus.Desc {
		return prometheus.NewDesc(name, help, nil, nil)
	}
	return &PoolStatsCollector{
		getPool: getPool,

		maxConns:          d("worker_pgxpool_max_conns", "Configured pool ceiling"),
		totalConns:        d("worker_pgxpool_total_conns", "Total conns: constructing + acquired + idle"),
		idleConns:         d("worker_pgxpool_idle_conns", "Established idle conns"),
		acquiredConns:     d("worker_pgxpool_acquired_conns", "Conns currently held by goroutines"),
		constructingConns: d("worker_pgxpool_constructing_conns", "Conns whose construction is still in progress"),

		newConns:        d("worker_pgxpool_new_conns_total", "Cumulative conns opened (growth after F0 means pool breathing, arm invalid)"),
		lifetimeDestroy: d("worker_pgxpool_lifetime_destroyed_total", "Conns destroyed due to MaxConnLifetime"),
		idleDestroy:     d("worker_pgxpool_idle_destroyed_total", "Conns destroyed due to MaxConnIdleTime"),
		acquireCount:    d("worker_pgxpool_acquire_count_total", "Cumulative successful Acquire calls"),
		// AcquireDuration — суммарная длительность ВСЕХ успешных Acquire,
		// включая мгновенные. Это НЕ время ожидания.
		acquireDuration: d("worker_pgxpool_acquire_duration_seconds_total", "Cumulative duration of all successful Acquire calls (not a wait time)"),
		canceledAcquire: d("worker_pgxpool_canceled_acquire_total", "Acquire calls canceled by context"),
		// Вот это — время ожидания. Go-сторонний аналог cl_waiting у PgBouncer.
		emptyAcquire:     d("worker_pgxpool_empty_acquire_count_total", "Acquires that had to wait because the pool was empty"),
		emptyAcquireWait: d("worker_pgxpool_empty_acquire_wait_seconds_total", "Cumulative wait time caused by an empty pool (Go-side analogue of cl_waiting)"),
	}
}

func (c *PoolStatsCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{
		c.maxConns, c.totalConns, c.idleConns, c.acquiredConns, c.constructingConns,
		c.newConns, c.lifetimeDestroy, c.idleDestroy, c.acquireCount,
		c.acquireDuration, c.canceledAcquire, c.emptyAcquire, c.emptyAcquireWait,
	} {
		ch <- desc
	}
}

func (c *PoolStatsCollector) Collect(ch chan<- prometheus.Metric) {
	pool := c.getPool()
	if pool == nil {
		// Пул ещё не создан: метрик нет, скрейп не падает.
		return
	}
	s := pool.Stat()

	g := func(desc *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, v)
	}
	ctr := func(desc *prometheus.Desc, v float64) {
		ch <- prometheus.MustNewConstMetric(desc, prometheus.CounterValue, v)
	}

	g(c.maxConns, float64(s.MaxConns()))
	g(c.totalConns, float64(s.TotalConns()))
	g(c.idleConns, float64(s.IdleConns()))
	g(c.acquiredConns, float64(s.AcquiredConns()))
	g(c.constructingConns, float64(s.ConstructingConns()))

	ctr(c.newConns, float64(s.NewConnsCount()))
	ctr(c.lifetimeDestroy, float64(s.MaxLifetimeDestroyCount()))
	ctr(c.idleDestroy, float64(s.MaxIdleDestroyCount()))
	ctr(c.acquireCount, float64(s.AcquireCount()))
	ctr(c.acquireDuration, s.AcquireDuration().Seconds())
	ctr(c.canceledAcquire, float64(s.CanceledAcquireCount()))
	ctr(c.emptyAcquire, float64(s.EmptyAcquireCount()))
	ctr(c.emptyAcquireWait, s.EmptyAcquireWaitTime().Seconds())
}
