package main

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

func latencyBuckets() []float64 {
	return prometheus.ExponentialBuckets(0.001, 1.4, 32)
}

type WorkerMetrics struct {
	ArmConfigInfo    *prometheus.GaugeVec
	BuildInfo        *prometheus.GaugeVec
	ArmMismatchTotal prometheus.Counter

	BidsCommittedTotal prometheus.Counter
	BidsFailedTotal    *prometheus.CounterVec
	DeadlockTotal      prometheus.Counter
	DuplicateTotal     prometheus.Counter
	SeqMissingTotal    prometheus.Counter
	MessagesConsumed   prometheus.Counter
	RowCountMismatch   *prometheus.CounterVec
	LockOrderViolation prometheus.Counter
	KafkaErrorsTotal   prometheus.Counter

	TResp prometheus.Histogram
	THold prometheus.Histogram
	TWait prometheus.Histogram
	BTrue prometheus.Histogram

	QueueDepth prometheus.Gauge
	QueueWait  prometheus.Histogram

	RebalanceDuration  prometheus.Histogram
	AssignedPartitions prometheus.Gauge

	KeffSumN        prometheus.Counter
	KeffSumNSq      prometheus.Counter
	KeffDistinctKey prometheus.Gauge

	TxnStartedTotal prometheus.Counter
	SlotIdleSeconds prometheus.Counter
}

func NewWorkerMetrics() *WorkerMetrics {
	m := &WorkerMetrics{
		ArmConfigInfo: promauto.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "worker_arm_config_info",
				Help: "Current experimental arm static configuration parameters",
			},
			[]string{"arm_id", "m", "k_eff", "theta", "c", "r_max", "commit_mode", "key_mode",
				"source", "s", "t1_ms", "t2_ms", "t1_jitter"},
		),
		BuildInfo: promauto.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "worker_build_info",
				Help: "Build identity of the running binary (git sha, Go toolchain)",
			},
			[]string{"git_sha", "go_version"},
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
			Help: "Total duplicate payload sequence numbers dropped (lower bound: window is per-pod)",
		}),
		SeqMissingTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_seq_missing_total",
			Help: "Messages arriving without payload.seq: dedup is disabled for them (arm invalid if non-zero)",
		}),
		MessagesConsumed: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_messages_consumed_total",
			Help: "Messages taken off the Kafka claim channel (cross-check against gateway bids_produced_total)",
		}),
		RowCountMismatch: promauto.NewCounterVec(
			prometheus.CounterOpts{
				Name: "worker_row_count_mismatch_total",
				Help: "Transactions where affected row count differed from nominal m (arm invalid if non-zero)",
			},
			[]string{"stage"},
		),
		LockOrderViolation: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_lock_order_violation_total",
			Help: "Locking SELECT returned rows out of ascending id order (arm invalid if non-zero)",
		}),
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
			Help:    "Duration of the SELECT ... FOR UPDATE statement (lock wait plus statement overhead; calibrate the overhead at N=1 in F1)",
			Buckets: latencyBuckets(),
		}),
		BTrue: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_b_true_ratio",
			Help:    "Per-transaction lock wait ratio T_wait/T_resp (distribution only; use _sum ratios for the point estimate)",
			Buckets: prometheus.LinearBuckets(0.0, 0.05, 21),
		}),

		QueueDepth: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "worker_queue_depth",
			Help: "Tasks waiting in the bounded worker queue (full queue means backpressure is real)",
		}),
		QueueWait: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_queue_wait_seconds",
			Help:    "Time a task spent in the worker queue before execution (Go-side queueing, excluded from T_resp)",
			Buckets: latencyBuckets(),
		}),

		RebalanceDuration: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "worker_rebalance_duration_seconds",
			Help:    "Duration of Kafka consumer group rebalances (must be zero inside a measurement window)",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0},
		}),
		AssignedPartitions: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "worker_assigned_partitions",
			Help: "Partitions currently claimed by this pod (retained across a cooperative rebalance)",
		}),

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
		ArmMismatchTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_arm_id_mismatch_total",
			Help: "Total messages discarded due to arm_id mismatch with current worker environment (arm invalid if non-zero)",
		}),

		TxnStartedTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_txn_started_total",
			Help: "source=self: transactions handed to ExecuteTxn; started - committed - failed = in flight, bounded by c per pod",
		}),
		// Решение 36: счётчик вместо gauge slot_active. Простой между
		// транзакциями длится доли миллисекунды и в скрейп раз в секунду не
		// попадает; сумма попадает вся. Недобор N = rate(idle) / c на под.
		SlotIdleSeconds: promauto.NewCounter(prometheus.CounterOpts{
			Name: "worker_slot_idle_seconds_total",
			Help: "source=self: wall time slots spent outside [BEGIN done, COMMIT done], summed over slots; failed txns count as idle",
		}),
	}

	for _, reason := range []string{
		"serialization_failure", "deadlock", "query_canceled",
		"context_canceled", "row_count_mismatch", "other", "sample_error",
	} {
		m.BidsFailedTotal.WithLabelValues(reason)
	}
	for _, stage := range []string{"lock", "update"} {
		m.RowCountMismatch.WithLabelValues(stage)
	}

	return m
}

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

		newConns:         d("worker_pgxpool_new_conns_total", "Cumulative conns opened (growth after F0 means pool breathing, arm invalid)"),
		lifetimeDestroy:  d("worker_pgxpool_lifetime_destroyed_total", "Conns destroyed due to MaxConnLifetime"),
		idleDestroy:      d("worker_pgxpool_idle_destroyed_total", "Conns destroyed due to MaxConnIdleTime"),
		acquireCount:     d("worker_pgxpool_acquire_count_total", "Cumulative successful Acquire calls"),
		acquireDuration:  d("worker_pgxpool_acquire_duration_seconds_total", "Cumulative duration of all successful Acquire calls (not a wait time)"),
		canceledAcquire:  d("worker_pgxpool_canceled_acquire_total", "Acquire calls canceled by context"),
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
