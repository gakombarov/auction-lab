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

var gitSHA string

var dbPoolRef atomic.Pointer[pgxpool.Pool]

var ready atomic.Bool

func main() {
	cfg := LoadConfig()

	if gitSHA == "" {
		log.Fatalf("[FATAL] build: gitSHA пуст — образ неидентифицируем; сборка обязана передать -ldflags -X main.gitSHA=<sha>")
	}

	gogc := debug.SetGCPercent(-1)
	debug.SetGCPercent(gogc)
	memLimit := debug.SetMemoryLimit(-1)

	log.Printf("[INIT] cfg GIT_SHA=%s (build)", gitSHA)
	log.Printf("[INIT] cfg GO_VERSION=%s (runtime)", runtime.Version())
	log.Printf("[INIT] cfg GOMAXPROCS=%d (runtime)", runtime.GOMAXPROCS(0))
	log.Printf("[INIT] cfg GOGC=%d (runtime)", gogc)
	log.Printf("[INIT] cfg GOMEMLIMIT=%d (runtime)", memLimit)

	mods := map[string]string{
		"github.com/IBM/sarama":   "unknown",
		"github.com/jackc/pgx/v5": "unknown",
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, d := range bi.Deps {
			if _, want := mods[d.Path]; want {
				mods[d.Path] = d.Version
			}
		}
	}
	log.Printf("[INIT] cfg SARAMA_MODULE=%s (build)", mods["github.com/IBM/sarama"])
	log.Printf("[INIT] cfg PGX_MODULE=%s (build)", mods["github.com/jackc/pgx/v5"])

	cfg.Dump()

	metrics := NewWorkerMetrics()
	metrics.ArmConfigInfo.WithLabelValues(
		cfg.ArmID, cfg.M, cfg.Keff, cfg.Theta, cfg.C, cfg.RMax, cfg.CommitMode, cfg.KeyMode,
		cfg.Source, cfg.ZipfS, cfg.T1Ms, cfg.T2Ms, cfg.T1Jitter,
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
	txnExecutor := NewTxnExecutor(dbPool, metrics, cfg.MNominal, cfg.ArmID)

	if cfg.Source == "self" {
		// Стенд A: ни консьюмера, ни очереди, ни группы — ребалансу внутри
		// окна неоткуда взяться.
		var ranges []lotRange
		if cfg.KeyMode == "disjoint_range" {
			ranges, err = LoadSlotRanges(ctx, dbPool, cfg.PodOrdinal, cfg.Concurrency, cfg.MNominal)
			if err != nil {
				log.Fatalf("[FATAL] %v", err)
			}
		}
		selfLoop, err := NewSelfLoop(cfg, ranges, txnExecutor, keffCounter, metrics)
		if err != nil {
			log.Fatalf("[FATAL] Init self loop failed: %v", err)
		}
		selfLoop.Start()
		log.Printf("[SELF] Started %d slots on pod ordinal %d, key_mode=%s", cfg.Concurrency, cfg.PodOrdinal, cfg.KeyMode)

		<-ctx.Done()
		log.Println("[SHUTDOWN] Signal received, stopping self loop")
		ready.Store(false)
		selfLoop.Stop(cfg.DrainTimeout)
	} else {
		dedup := NewSeqDeduplicator(cfg.DedupCap, metrics)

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

		if err := consumer.Close(); err != nil {
			log.Printf("[SHUTDOWN] Consumer close: %v", err)
		}
		workerPool.Stop(cfg.DrainTimeout)
	}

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

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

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
