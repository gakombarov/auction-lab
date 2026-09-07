package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// dbPoolRef позволяет поднять HTTP-сервер ДО инициализации пула: иначе во
// время прогрева проба получает connection refused вместо осмысленного 503,
// а при неудачном прогреве под уходит в CrashLoopBackOff без единой метрики.
var dbPoolRef atomic.Pointer[pgxpool.Pool]

func main() {
	cfg := LoadConfig()

	log.Printf("[INIT] Go Version: %s, GOMAXPROCS: %d, GOGC: %s, GOMEMLIMIT: %s",
		runtime.Version(), runtime.GOMAXPROCS(0), os.Getenv("GOGC"), os.Getenv("GOMEMLIMIT"))
	log.Printf("[INIT] Config: Concurrency=%d, QueueCap=%d, DedupCap=%d, MaxDBConns=%d, Topic=%s, Group=%s",
		cfg.Concurrency, cfg.QueueCap, cfg.DedupCap, cfg.MaxDBConns, cfg.KafkaTopic, cfg.KafkaGroup)
	log.Printf("[INIT] Timeouts: PoolWarmup=%v, Drain=%v, CommitInterval=%v",
		cfg.PoolWarmupTimeout, cfg.DrainTimeout, cfg.CommitInterval)
	log.Printf("[INIT] Arm Labels: arm_id=%s, m=%s, k_eff=%s, theta=%s, c=%s, r_max=%s, commit_mode=%s, key_mode=%s",
		cfg.ArmID, cfg.M, cfg.Keff, cfg.Theta, cfg.C, cfg.RMax, cfg.CommitMode, cfg.KeyMode)

	metrics := NewWorkerMetrics()
	metrics.ArmConfigInfo.WithLabelValues(
		cfg.ArmID, cfg.M, cfg.Keff, cfg.Theta, cfg.C, cfg.RMax, cfg.CommitMode, cfg.KeyMode,
	).Set(1.0)

	prometheus.MustRegister(NewPoolStatsCollector(func() *pgxpool.Pool {
		return dbPoolRef.Load()
	}))

	srv := startHTTPServer(cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbPool, err := InitPgxPool(ctx, cfg.DatabaseDSN, cfg.MaxDBConns)
	if err != nil {
		log.Fatalf("[FATAL] Init PostgreSQL pool failed: %v", err)
	}
	dbPoolRef.Store(dbPool)
	defer dbPool.Close()

	if err := WaitPoolWarm(ctx, dbPool, cfg.MaxDBConns, cfg.PoolWarmupTimeout); err != nil {
		log.Fatalf("[FATAL] %v", err)
	}

	keffCounter := NewKeffCounter(metrics)
	dedup := NewSeqDeduplicator(cfg.DedupCap, metrics)
	txnExecutor := NewTxnExecutor(dbPool, metrics, cfg.MNominal)

	workerPool := NewWorkerPool(cfg.Concurrency, cfg.QueueCap, txnExecutor, keffCounter)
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
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// Readiness: пул полностью установлен. Ф0 гейтится на этом же условии.
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		pool := dbPoolRef.Load()
		if pool == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("pool not initialised"))
			return
		}
		if got := EstablishedConns(pool); got < cfg.MaxDBConns {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, "pool warming up: %d/%d", got, cfg.MaxDBConns)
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
