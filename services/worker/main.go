package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// gitSHA проставляется линкером: -ldflags "-X main.gitSHA=<sha>".
// Символ обязан существовать в исходнике: -X по несуществующему символу
// линкер игнорирует молча, и образ выходит неидентифицируемым.
var gitSHA string

// dbPoolRef позволяет поднять HTTP-сервер ДО инициализации пула: иначе во
// время прогрева проба получает connection refused вместо осмысленного 503,
// а при неудачном прогреве под уходит в CrashLoopBackOff без единой метрики.
var dbPoolRef atomic.Pointer[pgxpool.Pool]

// ready — защёлка готовности. Ставится один раз, после прогрева пула, и больше
// не снимается. Проба обязана читать атомик, а не состояние пула: при
// MaxConns = c под насыщением любое обращение к пулу мигает ровно в
// интересной точке замера, а перезапуска (liveness снята) при этом всё равно
// не происходит — значит мигание даёт только шум в эндпоинтах.
var ready atomic.Bool

func main() {
	cfg := LoadConfig()

	if gitSHA == "" {
		log.Fatalf("[FATAL] build: gitSHA пуст — образ неидентифицируем; сборка обязана передать -ldflags -X main.gitSHA=<sha>")
	}

	// Рантайм читается ОБРАТНО, а не эхом переменных окружения: GOGC и
	// GOMEMLIMIT могут быть заданы, не применены или переопределены.
	// SetGCPercent(-1) выключает GC и возвращает прежнее значение — его
	// обязательно ставят на место. У SetMemoryLimit(-1) семантика другая:
	// отрицательный аргумент лимит не меняет, только читает.
	gogc := debug.SetGCPercent(-1)
	debug.SetGCPercent(gogc)
	memLimit := debug.SetMemoryLimit(-1)

	log.Printf("[INIT] cfg GIT_SHA=%s (build)", gitSHA)
	log.Printf("[INIT] cfg GO_VERSION=%s (runtime)", runtime.Version())
	log.Printf("[INIT] cfg GOMAXPROCS=%d (runtime)", runtime.GOMAXPROCS(0))
	log.Printf("[INIT] cfg GOGC=%d (runtime)", gogc)
	log.Printf("[INIT] cfg GOMEMLIMIT=%d (runtime)", memLimit)
	cfg.Dump()

	metrics := NewWorkerMetrics()
	metrics.ArmConfigInfo.WithLabelValues(
		cfg.ArmID, cfg.M, cfg.Keff, cfg.Theta, cfg.C, cfg.RMax, cfg.CommitMode, cfg.KeyMode,
	).Set(1.0)
	metrics.BuildInfo.WithLabelValues(gitSHA, runtime.Version()).Set(1.0)

	prometheus.MustRegister(NewPoolStatsCollector(func() *pgxpool.Pool {
		return dbPoolRef.Load()
	}))

	srv := startHTTPServer(cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbPool, err := InitPgxPool(ctx, cfg)
	if err != nil {
		log.Fatalf("[FATAL] Init PostgreSQL pool failed: %v", err)
	}
	dbPoolRef.Store(dbPool)
	defer dbPool.Close()

	if err := WaitPoolWarm(ctx, dbPool, cfg.PoolMaxConns, cfg.PoolWarmupTimeout); err != nil {
		log.Fatalf("[FATAL] %v", err)
	}
	ready.Store(true)

	keffCounter := NewKeffCounter(metrics)
	dedup := NewSeqDeduplicator(cfg.DedupCap, metrics)
	txnExecutor := NewTxnExecutor(dbPool, metrics, cfg.MNominal, cfg.ArmID)

	workerPool := NewWorkerPool(cfg.Concurrency, cfg.QueueCap, txnExecutor, keffCounter, metrics)
	workerPool.Start()
	log.Printf("[WORKER] Started %d goroutines with queue capacity %d", cfg.Concurrency, cfg.QueueCap)

	consumer, err := NewKafkaConsumer(cfg, workerPool, dedup, metrics)
	if err != nil {
		log.Fatalf("[FATAL] Init Kafka consumer failed: %v", err)
	}

	go func() {
		log.Printf("[KAFKA] Starting consumer loop on topic '%s'", cfg.KafkaTopic)
		if err := consumer.Run(ctx); err != nil {
			log.Printf("[ERROR] Consumer run terminated: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("[SHUTDOWN] Signal received, stopping components")
	ready.Store(false)

	// Порядок обязателен: сначала перестаём забирать сообщения, затем
	// дренируем уже принятые, и только потом гасим HTTP — чтобы Prometheus
	// успел снять последний скрейп с финальными счётчиками.
	if err := consumer.Close(); err != nil {
		log.Printf("[SHUTDOWN] Consumer close: %v", err)
	}
	workerPool.Stop(cfg.DrainTimeout)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)

	sn, snsq, distinct := keffCounter.Snapshot()
	log.Printf("[SHUTDOWN] K_eff raw counters (this pod only): SumN=%d, SumNSq=%d, DistinctKeys=%d", sn, snsq, distinct)
	log.Println("[SHUTDOWN] Worker process cleanly finished")
}

func startHTTPServer(cfg *Config) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())

	// Liveness: процесс жив. Не должен зависеть от состояния пула, иначе
	// kubelet начнёт перезапускать под во время затяжного прогрева.
	// В манифесте livenessProbe снята вовсе: перезапуск пода — ребаланс,
	// обнуление Sigma n и переигранные офсеты, то есть тихая порча арма.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// Readiness: защёлка, поставленная после прогрева пула. Ни одного
	// обращения к пулу.
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("pool warming up"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready"))
	})

	srv := &http.Server{Addr: cfg.MetricsAddr, Handler: mux}

	go func() {
		log.Printf("[HTTP] Metrics and probe server listening on %s", cfg.MetricsAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[FATAL] HTTP server failed: %v", err)
		}
	}()

	return srv
}
