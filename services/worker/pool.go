package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type WorkerTask struct {
	Payload  *BidPayload
	Enqueued time.Time
	Done     chan struct{}
	Err      error
}

type WorkerPool struct {
	concurrency int
	taskQueue   chan *WorkerTask
	executor    *TxnExecutor
	keff        *KeffCounter
	metrics     *WorkerMetrics

	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
	quit     chan struct{}
	quitOnce sync.Once
}

func InitPgxPool(ctx context.Context, cfg *Config) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseDSN)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}

	poolCfg.MaxConns = cfg.PoolMaxConns
	poolCfg.MinConns = cfg.PoolMinConns
	poolCfg.MaxConnLifetime = cfg.PoolMaxConnLifetime
	poolCfg.MaxConnLifetimeJitter = cfg.PoolLifetimeJitter
	poolCfg.MaxConnIdleTime = cfg.PoolMaxConnIdleTime
	poolCfg.HealthCheckPeriod = cfg.PoolHealthCheckPeriod

	poolCfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	pgxDump := []struct {
		key   string
		value any
	}{
		{"PGX_MAX_CONNS", poolCfg.MaxConns},
		{"PGX_MIN_CONNS", poolCfg.MinConns},
		{"PGX_MAX_CONN_LIFETIME", poolCfg.MaxConnLifetime},
		{"PGX_MAX_CONN_LIFETIME_JITTER", poolCfg.MaxConnLifetimeJitter},
		{"PGX_MAX_CONN_IDLE_TIME", poolCfg.MaxConnIdleTime},
		{"PGX_HEALTH_CHECK_PERIOD", poolCfg.HealthCheckPeriod},
		{"PGX_EXEC_MODE", poolCfg.ConnConfig.DefaultQueryExecMode},
		{"PGX_HOST", poolCfg.ConnConfig.Host},
		{"PGX_PORT", poolCfg.ConnConfig.Port},
		{"PGX_DATABASE", poolCfg.ConnConfig.Database},
		{"PGX_USER", poolCfg.ConnConfig.User},
	}
	for _, d := range pgxDump {
		log.Printf("[INIT] cfg %s=%v (derived)", d.key, d.value)
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}

	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	defer pingCancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}

	return pool, nil
}

func EstablishedConns(pool *pgxpool.Pool) int32 {
	if pool == nil {
		return 0
	}
	s := pool.Stat()
	return s.TotalConns() - s.ConstructingConns()
}

func WaitPoolWarm(ctx context.Context, pool *pgxpool.Pool, want int32, timeout time.Duration) error {
	started := time.Now()
	deadline := started.Add(timeout)

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		established := EstablishedConns(pool)
		if established >= want {
			log.Printf("[INIT] Database pool warm: established=%d/%d in %v", established, want, time.Since(started).Round(time.Millisecond))
			return nil
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("pool warmup aborted at %d/%d conns: %w", established, want, ctx.Err())
		case <-ticker.C:
			if time.Now().After(deadline) {
				s := pool.Stat()
				return fmt.Errorf("pool warmup timed out after %v: established=%d/%d (idle=%d, acquired=%d, constructing=%d)",
					timeout, established, want, s.IdleConns(), s.AcquiredConns(), s.ConstructingConns())
			}
		}
	}
}

func NewWorkerPool(concurrency int, queueCap int, executor *TxnExecutor, keff *KeffCounter, metrics *WorkerMetrics) *WorkerPool {
	ctx, cancel := context.WithCancel(context.Background())
	return &WorkerPool{
		concurrency: concurrency,
		taskQueue:   make(chan *WorkerTask, queueCap),
		executor:    executor,
		keff:        keff,
		metrics:     metrics,
		ctx:         ctx,
		cancel:      cancel,
		quit:        make(chan struct{}),
	}
}

func (p *WorkerPool) Start() {
	for i := 0; i < p.concurrency; i++ {
		p.wg.Add(1)
		go p.workerLoop()
	}
}

func (p *WorkerPool) Submit(ctx context.Context, payload *BidPayload) (*WorkerTask, error) {
	task := &WorkerTask{
		Payload:  payload,
		Enqueued: time.Now(),
		Done:     make(chan struct{}),
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.quit:
		return nil, errors.New("worker pool is draining")
	case <-p.ctx.Done():
		return nil, errors.New("worker pool stopped")
	case p.taskQueue <- task:
		p.metrics.QueueDepth.Set(float64(len(p.taskQueue)))
		return task, nil
	}
}

func (p *WorkerPool) workerLoop() {
	defer p.wg.Done()

	for {
		select {
		case task := <-p.taskQueue:
			p.execute(task)
			continue
		default:
		}

		select {
		case task := <-p.taskQueue:
			p.execute(task)
		case <-p.quit:
			return
		case <-p.ctx.Done():
			return
		}
	}
}

func (p *WorkerPool) execute(task *WorkerTask) {
	p.metrics.QueueDepth.Set(float64(len(p.taskQueue)))
	p.metrics.QueueWait.Observe(time.Since(task.Enqueued).Seconds())

	_, err := p.executor.ExecuteTxn(p.ctx, task.Payload)
	task.Err = err

	if err == nil {
		p.keff.Observe(task.Payload.LotIDs)
	}

	close(task.Done)
}

func (p *WorkerPool) Stop(drainTimeout time.Duration) {
	p.quitOnce.Do(func() { close(p.quit) })

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Printf("[SHUTDOWN] Worker pool drained gracefully")
	case <-time.After(drainTimeout):
		log.Printf("[SHUTDOWN] Drain timeout %v exceeded, aborting in-flight transactions", drainTimeout)
		p.cancel()
		<-done
	}

	// Отпускаем всех, кто ждёт Done по задачам, не попавшим в обработку.
	for {
		select {
		case task := <-p.taskQueue:
			task.Err = context.Canceled
			close(task.Done)
		default:
			p.metrics.QueueDepth.Set(0)
			return
		}
	}
}
