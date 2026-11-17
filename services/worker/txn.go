package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type BidPayload struct {
	LotIDs   []int64 `json:"lot_ids"`
	T1Ms     float64 `json:"t1_ms"`
	T2Ms     float64 `json:"t2_ms"`
	ArmID    string  `json:"arm_id"`
	Seq      uint64  `json:"seq"`
	BidderID int64   `json:"bidder_id"`
	Amount   float64 `json:"amount"`
}

type TxnExecutor struct {
	pool         *pgxpool.Pool
	metrics      *WorkerMetrics
	mNominal     int
	currentArmID string
}

func NewTxnExecutor(pool *pgxpool.Pool, metrics *WorkerMetrics, mNominal int, currentArmID string) *TxnExecutor {
	return &TxnExecutor{
		pool:         pool,
		metrics:      metrics,
		mNominal:     mNominal,
		currentArmID: currentArmID,
	}
}

func (e *TxnExecutor) ExecuteTxn(ctx context.Context, payload *BidPayload) (*TxnTimings, error) {
	if payload.ArmID != e.currentArmID {
		e.metrics.ArmMismatchTotal.Inc()
		e.metrics.BidsFailedTotal.WithLabelValues("arm_mismatch").Inc()
		return nil, fmt.Errorf("arm_id mismatch: payload=%s, worker=%s", payload.ArmID, e.currentArmID)
	}

	if len(payload.LotIDs) == 0 {
		e.metrics.BidsFailedTotal.WithLabelValues("empty_payload").Inc()
		return nil, errors.New("lot_ids is empty")
	}

	sortedIDs := make([]int64, len(payload.LotIDs))
	copy(sortedIDs, payload.LotIDs)
	sort.Slice(sortedIDs, func(i, j int) bool { return sortedIDs[i] < sortedIDs[j] })

	t1Sec := payload.T1Ms / 1000.0
	t2Sec := payload.T2Ms / 1000.0

	timings := &TxnTimings{}

	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		e.metrics.BidsFailedTotal.WithLabelValues("pool_acquire_error").Inc()
		return nil, err
	}
	defer conn.Release()

	timings.TBeginStart = time.Now()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		e.handleTxError(err)
		return nil, err
	}
	timings.TBeginDone = time.Now()

	defer func() {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}()

	if t1Sec > 0 {
		if _, err = tx.Exec(ctx, "SELECT pg_sleep($1)", t1Sec); err != nil {
			e.handleTxError(err)
			return nil, err
		}
	}

	timings.TLockStart = time.Now()
	rows, err := tx.Query(ctx, "SELECT id FROM lots WHERE id = ANY($1) ORDER BY id FOR UPDATE", sortedIDs)
	if err != nil {
		e.handleTxError(err)
		return nil, err
	}

	// Порядок захвата проверяется по факту, а не по форме плана. На текущей
	// схеме планировщик отдаёт LockRows -> Index Scan по lots_pkey и Sort
	// выкидывает: выход индексного скана по = ANY уже упорядочен. Но стоит
	// статистике сдвинуться в сторону Bitmap Heap Scan — и без Sort порядок
	// станет физическим, то есть недетерминированным, а дедлоки появятся
	// механизмом, которого в модели нет. Сканирование id бесплатно: строки
	// всё равно вычитываются.
	locked := 0
	var prevID int64
	outOfOrder := false
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			e.handleTxError(err)
			return nil, err
		}
		if locked > 0 && id <= prevID {
			outOfOrder = true
		}
		prevID = id
		locked++
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		e.handleTxError(err)
		return nil, err
	}
	if outOfOrder {
		e.metrics.LockOrderViolation.Inc()
	}
	timings.TLockAcquired = time.Now()

	e.assertRowCount("lock", int64(locked), len(sortedIDs))

	if t2Sec > 0 {
		if _, err = tx.Exec(ctx, "SELECT pg_sleep($1)", t2Sec); err != nil {
			e.handleTxError(err)
			return nil, err
		}
	}

	tag, err := tx.Exec(ctx, `
		UPDATE lots
		SET current_bid = current_bid + $2,
		    bid_count = bid_count + 1,
		    last_bidder_id = $3,
		    version = version + 1,
		    updated_at = clock_timestamp()
		WHERE id = ANY($1)`,
		sortedIDs, payload.Amount, payload.BidderID,
	)
	if err != nil {
		e.handleTxError(err)
		return nil, err
	}

	e.assertRowCount("update", tag.RowsAffected(), len(sortedIDs))

	timings.TCommitStart = time.Now()
	if err = tx.Commit(ctx); err != nil {
		e.handleTxError(err)
		return nil, err
	}
	timings.TCommitDone = time.Now()

	timings.Finalize()
	e.metrics.BidsCommittedTotal.Inc()
	e.metrics.TResp.Observe(timings.TResp)
	e.metrics.THold.Observe(timings.THold)
	e.metrics.TWait.Observe(timings.TWait)
	e.metrics.BTrue.Observe(timings.BTrue)

	return timings, nil
}

func (e *TxnExecutor) assertRowCount(stage string, got int64, wantPayload int) {
	if got != int64(wantPayload) {
		e.metrics.RowCountMismatch.WithLabelValues(stage).Inc()
		return
	}
	if e.mNominal > 0 && got != int64(e.mNominal) {
		e.metrics.RowCountMismatch.WithLabelValues(stage).Inc()
	}
}

func (e *TxnExecutor) handleTxError(err error) {
	if errors.Is(err, context.Canceled) {
		e.metrics.BidsFailedTotal.WithLabelValues("context_canceled").Inc()
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		e.metrics.BidsFailedTotal.WithLabelValues("context_deadline").Inc()
		return
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40P01":
			e.metrics.DeadlockTotal.Inc()
			e.metrics.BidsFailedTotal.WithLabelValues("deadlock").Inc()
		case "40001":
			e.metrics.BidsFailedTotal.WithLabelValues("serialization_failure").Inc()
		case "57014":
			e.metrics.BidsFailedTotal.WithLabelValues("query_canceled").Inc()
		default:
			e.metrics.BidsFailedTotal.WithLabelValues(pgErr.Code).Inc()
		}
		return
	}
	e.metrics.BidsFailedTotal.WithLabelValues("unknown").Inc()
}
