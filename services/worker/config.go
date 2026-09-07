package main

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config — полный набор параметров воркера.
//
// Принцип: ни один параметр, влияющий на измерение, не остаётся на дефолте
// библиотеки. Всё, что здесь перечислено, дампится в [INIT] и проверяется
// в `make check`. Дефолты библиотек молча меняются между версиями — checklist
// такое не ловит, дамп ловит.
type Config struct {
	DatabaseDSN       string
	MaxDBConns        int32
	PoolWarmupTimeout time.Duration

	KafkaBrokers   []string
	KafkaTopic     string
	KafkaGroup     string
	CommitInterval time.Duration

	// Kafka: пины поверх дефолтов sarama.
	KafkaMaxProcessingTime time.Duration
	KafkaSessionTimeout    time.Duration
	KafkaHeartbeatInterval time.Duration
	KafkaRebalanceTimeout  time.Duration
	KafkaMaxWaitTime       time.Duration
	KafkaChannelBufferSize int
	KafkaFetchMin          int32
	KafkaFetchDefault      int32
	KafkaFetchMax          int32

	Concurrency  int
	QueueCap     int
	DedupCap     int
	DrainTimeout time.Duration

	MetricsAddr string

	ArmID      string
	M          string
	Keff       string
	Theta      string
	C          string
	RMax       string
	CommitMode string
	KeyMode    string

	// MNominal — заявленный размер множества записи. Используется как
	// эталон для проверки RowsAffected. 0 отключает проверку.
	MNominal int
}

func LoadConfig() *Config {
	brokersStr := getEnv("KAFKA_BROKERS", "auction-cluster-kafka-bootstrap.auction-lab.svc:9092")
	brokers := strings.Split(brokersStr, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	concurrency := getEnvInt("WORKER_CONCURRENCY", 24)
	queueCap := getEnvInt("WORKER_QUEUE_CAP", concurrency*4)
	dedupCap := getEnvInt("WORKER_DEDUP_CAP", 50000)

	armM := getEnv("ARM_M", "4")
	mNominal, err := strconv.Atoi(armM)
	if err != nil {
		mNominal = 0
	}

	return &Config{
		DatabaseDSN:       getEnv("DATABASE_DSN", "postgres://auction_user:auction_pass@auction-pgbouncer:6432/auction?sslmode=disable"),
		MaxDBConns:        int32(getEnvInt("MAX_DB_CONNS", concurrency)),
		PoolWarmupTimeout: getEnvDuration("POOL_WARMUP_TIMEOUT_MS", 60*time.Second),

		KafkaBrokers:   brokers,
		KafkaTopic:     getEnv("KAFKA_TOPIC", "bids"),
		KafkaGroup:     getEnv("KAFKA_GROUP", "worker-group"),
		CommitInterval: getEnvDuration("KAFKA_COMMIT_INTERVAL_MS", 5*time.Second),

		KafkaMaxProcessingTime: getEnvDuration("KAFKA_MAX_PROCESSING_TIME_MS", 10*time.Second),
		KafkaSessionTimeout:    getEnvDuration("KAFKA_SESSION_TIMEOUT_MS", 20*time.Second),
		KafkaHeartbeatInterval: getEnvDuration("KAFKA_HEARTBEAT_INTERVAL_MS", 6*time.Second),
		KafkaRebalanceTimeout:  getEnvDuration("KAFKA_REBALANCE_TIMEOUT_MS", 30*time.Second),
		KafkaMaxWaitTime:       getEnvDuration("KAFKA_MAX_WAIT_TIME_MS", 500*time.Millisecond),
		KafkaChannelBufferSize: getEnvInt("KAFKA_CHANNEL_BUFFER_SIZE", 256),
		KafkaFetchMin:          int32(getEnvInt("KAFKA_FETCH_MIN", 1)),
		KafkaFetchDefault:      int32(getEnvInt("KAFKA_FETCH_DEFAULT", 1048576)),
		KafkaFetchMax:          int32(getEnvInt("KAFKA_FETCH_MAX", 0)),

		Concurrency:  concurrency,
		QueueCap:     queueCap,
		DedupCap:     dedupCap,
		DrainTimeout: getEnvDuration("SHUTDOWN_DRAIN_TIMEOUT_MS", 20*time.Second),

		MetricsAddr: getEnv("METRICS_ADDR", ":9091"),

		ArmID:      getEnv("ARM_ID", "unknown"),
		M:          armM,
		Keff:       getEnv("ARM_KEFF", "715"),
		Theta:      getEnv("ARM_THETA", "0.30"),
		C:          strconv.Itoa(concurrency),
		RMax:       getEnv("ARM_R_MAX", "16"),
		CommitMode: getEnv("ARM_COMMIT_MODE", "batch_5s"),
		KeyMode:    getEnv("ARM_KEY_MODE", "random"),
		MNominal:   mNominal,
	}
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if val := os.Getenv(key); val != "" {
		if intVal, err := strconv.Atoi(val); err == nil {
			return intVal
		}
	}
	return fallback
}

// getEnvDuration читает значение в миллисекундах.
func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if val := os.Getenv(key); val != "" {
		if ms, err := strconv.Atoi(val); err == nil && ms >= 0 {
			return time.Duration(ms) * time.Millisecond
		}
	}
	return fallback
}
