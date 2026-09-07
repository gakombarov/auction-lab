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
	Payload *BidPayload
	Done    chan struct{}
	Err     error
}

type WorkerPool struct {
	concurrency int
	taskQueue   chan *WorkerTask
	executor    *TxnExecutor
	keff        *KeffCounter

	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
	quit     chan struct{}
	quitOnce sync.Once
}

// InitPgxPool создаёт пул с полностью зафиксированным жизненным циклом соединений.
//
// MaxConnLifetime/MaxConnIdleTime = 0 в pgxpool означают НЕ «бесконечно», а
// «истекло в момент создания»: maxAgeTime = time.Now().Add(0), и с pgx v5.10.0
// Acquire уничтожает протухшее соединение до выдачи, из-за чего каждый Acquire
// падает с «too many failed attempts acquiring connection». Отсюда явные
// большие величины, заведомо превышающие длительность самого долгого арма.
func InitPgxPool(ctx context.Context, dsn string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}

	cfg.MaxConns = maxConns
	cfg.MinConns = maxConns
	cfg.MaxConnLifetime = 24 * time.Hour
	cfg.MaxConnLifetimeJitter = 0
	cfg.MaxConnIdleTime = 24 * time.Hour
	cfg.HealthCheckPeriod = 1 * time.Minute

	// Обязательно для PgBouncer в transaction mode: клиент не должен
	// полагаться на именованные prepared statements.
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	log.Printf("[INIT] PgxPool Config: MaxConns=%d, MinConns=%d, MaxConnLifetime=%v, MaxConnLifetimeJitter=%v, MaxConnIdleTime=%v, HealthCheckPeriod=%v, ExecMode=%v",
		cfg.MaxConns, cfg.MinConns, cfg.MaxConnLifetime, cfg.MaxConnLifetimeJitter,
		cfg.MaxConnIdleTime, cfg.HealthCheckPeriod, cfg.ConnConfig.DefaultQueryExecMode)

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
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

// EstablishedConns — число полностью установленных соединений.
//
// Stat().TotalConns() = ConstructingConns + AcquiredConns + IdleConns, то есть
// включает соединения, которые ещё СТРОЯТСЯ. Гейт прогрева по TotalConns
// снимается раньше времени. Вычитаем строящиеся.
func EstablishedConns(pool *pgxpool.Pool) int32 {
	if pool == nil {
		return 0
	}
	s := pool.Stat()
	return s.TotalConns() - s.ConstructingConns()
}

// WaitPoolWarm блокируется до полного прогрева пула.
//
// MinConns создаются фоновой горутиной внутри pgxpool, а Ping гарантирует
// ровно одно соединение. Без этого гейта Ф0 стартует на холодном пуле.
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

func NewWorkerPool(concurrency int, queueCap int, executor *TxnExecutor, keff *KeffCounter) *WorkerPool {
	ctx, cancel := context.WithCancel(context.Background())
	return &WorkerPool{
		concurrency: concurrency,
		taskQueue:   make(chan *WorkerTask, queueCap),
		executor:    executor,
		keff:        keff,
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

// Submit кладёт задачу в очередь. При переполнении блокирует поток Kafka
// consumer — это и есть backpressure.
func (p *WorkerPool) Submit(ctx context.Context, payload *BidPayload) (*WorkerTask, error) {
	task := &WorkerTask{
		Payload: payload,
		Done:    make(chan struct{}),
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.quit:
		return nil, errors.New("worker pool is draining")
	case <-p.ctx.Done():
		return nil, errors.New("worker pool stopped")
	case p.taskQueue <- task:
		return task, nil
	}
}

// workerLoop приоритезирует разбор очереди над выходом: пока в очереди есть
// задачи, quit не рассматривается. Нужно для graceful drain при scale-down,
// который KEDA выполняет прямо внутри Ф3.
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
	_, err := p.executor.ExecuteTxn(p.ctx, task.Payload)
	task.Err = err

	// K_eff считается ТОЛЬКО по закоммиченным транзакциям: откат не
	// инкрементирует lots.bid_count, и учёт откатов здесь развёл бы
	// воркерный Sigma n с эталоном в БД. Смещение при этом не случайное —
	// падают преимущественно транзакции на самых горячих строках.
	if err == nil {
		p.keff.Observe(task.Payload.LotIDs)
	}

	close(task.Done)
}

// Stop даёт воркерам drainTimeout на завершение текущих транзакций, после чего
// отменяет их принудительно. Резкая отмена пишет всплеск context_canceled
// в bids_failed_total, поэтому drainTimeout должен быть меньше
// terminationGracePeriodSeconds пода.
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
			return
		}
	}
}
