package main

import (
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	ArmID      string
	M          string
	Keff       string
	Theta      string
	C          string
	RMax       string
	CommitMode string
	KeyMode    string

	MNominal int

	DatabaseDSN         string
	DatabaseDSNRedacted string

	PoolMinConns          int32
	PoolMaxConns          int32
	PoolMaxConnLifetime   time.Duration
	PoolMaxConnIdleTime   time.Duration
	PoolHealthCheckPeriod time.Duration
	PoolLifetimeJitter    time.Duration
	PoolWarmupTimeout     time.Duration

	KafkaBrokers   []string
	KafkaTopic     string
	KafkaGroup     string
	CommitInterval time.Duration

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

	entries []configEntry
}

type configEntry struct {
	Key    string
	Value  string
	Source string
}

const (
	srcEnv     = "env"
	srcDefault = "default"
	srcDerived = "derived"
)

var policedPrefixes = []string{"ARM_", "PG_", "KAFKA_", "WORKER_", "POOL_", "SHUTDOWN_"}

var serviceLinkKey = regexp.MustCompile(`^[A-Z0-9_]+_(SERVICE_HOST|SERVICE_PORT.*|PORT|PORT_[0-9]+_(TCP|UDP).*)$`)

var (
	armIDPattern   = regexp.MustCompile(`^[a-z][a-z0-9_]{2,31}$`)
	armModePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{2,15}$`)
)

type loader struct {
	used    map[string]bool
	entries []configEntry
	errs    []string
}

func newLoader() *loader {
	return &loader{used: make(map[string]bool)}
}

func (l *loader) record(key, value, source string) {
	l.entries = append(l.entries, configEntry{Key: key, Value: value, Source: source})
}

func (l *loader) errf(format string, args ...any) {
	l.errs = append(l.errs, fmt.Sprintf(format, args...))
}

// lookup помечает ключ прочитанным независимо от того, задан он или нет:
// «прочитан» здесь означает «код о нём знает».
func (l *loader) lookup(key string) (string, bool) {
	l.used[key] = true
	val, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(val) == "" {
		return "", false
	}
	return strings.TrimSpace(val), true
}

func (l *loader) str(key, def string) string {
	if val, ok := l.lookup(key); ok {
		l.record(key, val, srcEnv)
		return val
	}
	l.record(key, def, srcDefault)
	return def
}

// required не имеет дефолта: отсутствие ключа — отказ старта, а не тихая
// подстановка.
func (l *loader) required(key string, pattern *regexp.Regexp) string {
	val, ok := l.lookup(key)
	if !ok {
		l.errf("%s обязателен и не задан", key)
		l.record(key, "<MISSING>", srcEnv)
		return ""
	}
	if pattern != nil && !pattern.MatchString(val) {
		// Проверка по ФОРМЕ, а не по пустоте: непустой плейсхолдер
		// `{{ arm_id }}` проверку на пустоту проходит (прецедент 2026-09-07).
		l.errf("%s=%q не соответствует форме %s", key, val, pattern.String())
	}
	l.record(key, val, srcEnv)
	return val
}

func (l *loader) requiredNum(key string, min, max float64) string {
	val, ok := l.lookup(key)
	if !ok {
		l.errf("%s обязателен и не задан", key)
		l.record(key, "<MISSING>", srcEnv)
		return ""
	}
	f, err := strconv.ParseFloat(val, 64)
	switch {
	case err != nil:
		l.errf("%s=%q не число", key, val)
	case f < min || f > max:
		l.errf("%s=%s вне диапазона [%g; %g]", key, val, min, max)
	}
	l.record(key, val, srcEnv)
	return val
}

func (l *loader) secret(key string) string {
	val, ok := l.lookup(key)
	if !ok {
		l.errf("%s обязателен и не задан", key)
	}
	l.record(key, "***", srcEnv)
	return val
}

func (l *loader) intVal(key string, def int) int {
	val, ok := l.lookup(key)
	if !ok {
		l.record(key, strconv.Itoa(def), srcDefault)
		return def
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		l.errf("%s=%q не целое", key, val)
		l.record(key, val, srcEnv)
		return def
	}
	l.record(key, val, srcEnv)
	return n
}

func (l *loader) durVal(key string, unit time.Duration, def time.Duration) time.Duration {
	val, ok := l.lookup(key)
	if !ok {
		l.record(key, strconv.FormatInt(int64(def/unit), 10), srcDefault)
		return def
	}
	n, err := strconv.Atoi(val)
	if err != nil || n < 0 {
		l.errf("%s=%q не неотрицательное целое", key, val)
		l.record(key, val, srcEnv)
		return def
	}
	l.record(key, val, srcEnv)
	return time.Duration(n) * unit
}

func (l *loader) derived(key, value string) {
	l.record(key, value, srcDerived)
}

// assertAllRead — вторая половина механизма источников: ключ, объявленный в
// ConfigMap и не прочитанный ни одним параметром, валит старт. Без этого
// PG_POOL_HEALTH_CHECK_PERIOD_SEC может годами лежать в arm.env, пока код
// берёт дефолт pgx (прецедент 2026-09-07).
func (l *loader) assertAllRead() {
	for _, kv := range os.Environ() {
		key, _, _ := strings.Cut(kv, "=")
		policed := false
		for _, p := range policedPrefixes {
			if strings.HasPrefix(key, p) {
				policed = true
				break
			}
		}
		if !policed || serviceLinkKey.MatchString(key) {
			continue
		}
		if !l.used[key] {
			l.errf("ключ %s задан в окружении и не прочитан ни одним параметром", key)
		}
	}
}

func LoadConfig() *Config {
	l := newLoader()
	cfg := &Config{}

	// --- идентификация арма -------------------------------------------------
	cfg.ArmID = l.required("ARM_ID", armIDPattern)
	cfg.M = l.requiredNum("ARM_M", 1, 64)
	cfg.Keff = l.requiredNum("ARM_KEFF", 1, 1e9)
	cfg.Theta = l.requiredNum("ARM_THETA", 0, 100)
	cfg.RMax = l.requiredNum("ARM_R_MAX", 1, 1024)
	cfg.CommitMode = l.required("ARM_COMMIT_MODE", armModePattern)
	cfg.KeyMode = l.required("ARM_KEY_MODE", armModePattern)

	if m, err := strconv.Atoi(cfg.M); err == nil {
		cfg.MNominal = m
	} else if cfg.M != "" {
		l.errf("ARM_M=%q должен быть целым: он же эталон для RowsAffected", cfg.M)
	}
	if cfg.KeyMode != "" && cfg.KeyMode != "random" && cfg.KeyMode != "lot_id" {
		l.errf("ARM_KEY_MODE=%q: допустимы random и lot_id (H7)", cfg.KeyMode)
	}

	// --- PostgreSQL ---------------------------------------------------------
	pgHost := l.str("PG_HOST", "pgbouncer")
	pgPort := l.str("PG_PORT", "6432")
	pgDatabase := l.str("PG_DATABASE", "auction")
	pgUser := l.str("PG_USER", "auction_user")
	pgSSLMode := l.str("PG_SSLMODE", "disable")
	pgPassword := l.secret("PG_PASSWORD")

	// DSN собирается здесь, а не в манифесте: иначе PG_HOST/PORT/DATABASE/USER
	// лежат в ConfigMap мёртвым грузом, а фактический адрес БД живёт в
	// deployment.yaml — два источника правды на один параметр.
	cfg.DatabaseDSN = buildDSN(pgHost, pgPort, pgDatabase, pgUser, pgPassword, pgSSLMode)
	// Отредактированный DSN собирается строкой, а не через url.UserPassword:
	// экранирование превратило бы маску в %2A%2A%2A и сделало бы дамп
	// нечитаемым при сверке.
	cfg.DatabaseDSNRedacted = fmt.Sprintf("postgres://%s:***@%s/%s?sslmode=%s",
		pgUser, net.JoinHostPort(pgHost, pgPort), pgDatabase, pgSSLMode)
	l.derived("DATABASE_DSN", cfg.DatabaseDSNRedacted)

	cfg.PoolMinConns = int32(l.intVal("PG_POOL_MIN_CONNS", 24))
	cfg.PoolMaxConns = int32(l.intVal("PG_POOL_MAX_CONNS", 24))
	cfg.PoolMaxConnLifetime = l.durVal("PG_POOL_MAX_CONN_LIFETIME_SEC", time.Second, 86400*time.Second)
	cfg.PoolMaxConnIdleTime = l.durVal("PG_POOL_MAX_CONN_IDLE_TIME_SEC", time.Second, 86400*time.Second)
	cfg.PoolHealthCheckPeriod = l.durVal("PG_POOL_HEALTH_CHECK_PERIOD_SEC", time.Second, 86400*time.Second)
	cfg.PoolLifetimeJitter = l.durVal("PG_POOL_MAX_CONN_LIFETIME_JITTER_SEC", time.Second, 0)
	// Наполнение серверного пула PgBouncer с нуля замерено в 133 с (§4.3).
	// Дефолт 60 с заставлял воркер сдаваться раньше, чем БД готова, и это
	// выглядело как поломка воркера.
	cfg.PoolWarmupTimeout = l.durVal("POOL_WARMUP_TIMEOUT_MS", time.Millisecond, 300*time.Second)

	// --- Kafka --------------------------------------------------------------
	brokersStr := l.str("KAFKA_BOOTSTRAP_SERVERS", "auction-cluster-kafka-bootstrap:9092")
	for _, b := range strings.Split(brokersStr, ",") {
		if b = strings.TrimSpace(b); b != "" {
			cfg.KafkaBrokers = append(cfg.KafkaBrokers, b)
		}
	}
	cfg.KafkaTopic = l.str("KAFKA_TOPIC", "bids")
	cfg.KafkaGroup = l.str("KAFKA_CONSUMER_GROUP", "worker-group")
	cfg.CommitInterval = l.durVal("KAFKA_COMMIT_INTERVAL_MS", time.Millisecond, 5*time.Second)

	cfg.KafkaMaxProcessingTime = l.durVal("KAFKA_MAX_PROCESSING_TIME_MS", time.Millisecond, 10*time.Second)
	cfg.KafkaSessionTimeout = l.durVal("KAFKA_SESSION_TIMEOUT_MS", time.Millisecond, 20*time.Second)
	cfg.KafkaHeartbeatInterval = l.durVal("KAFKA_HEARTBEAT_INTERVAL_MS", time.Millisecond, 6*time.Second)
	cfg.KafkaRebalanceTimeout = l.durVal("KAFKA_REBALANCE_TIMEOUT_MS", time.Millisecond, 30*time.Second)
	cfg.KafkaMaxWaitTime = l.durVal("KAFKA_MAX_WAIT_TIME_MS", time.Millisecond, 500*time.Millisecond)
	// ChannelBufferSize у sarama — НА ПАРТИЦИЮ. При 64 партициях дефолтные 256
	// дают 16384 сообщения скрытого буфера ПЕРЕД ограниченной очередью пула,
	// после чего backpressure перестаёт быть backpressure.
	cfg.KafkaChannelBufferSize = l.intVal("KAFKA_CHANNEL_BUFFER_SIZE", 16)
	cfg.KafkaFetchMin = int32(l.intVal("KAFKA_FETCH_MIN_BYTES", 1))
	cfg.KafkaFetchDefault = int32(l.intVal("KAFKA_FETCH_DEFAULT_BYTES", 65536))
	cfg.KafkaFetchMax = int32(l.intVal("KAFKA_FETCH_MAX_BYTES", 262144))

	// --- воркер -------------------------------------------------------------
	cfg.Concurrency = l.intVal("WORKER_CONCURRENCY", 24)
	cfg.QueueCap = l.intVal("WORKER_QUEUE_CAP", 96)
	cfg.DedupCap = l.intVal("WORKER_DEDUP_CAP", 50000)
	cfg.MetricsAddr = l.str("WORKER_METRICS_ADDR", ":9091")
	cfg.DrainTimeout = l.durVal("SHUTDOWN_DRAIN_TIMEOUT_MS", time.Millisecond, 20*time.Second)

	cfg.C = strconv.Itoa(cfg.Concurrency)
	l.derived("ARM_C", cfg.C)

	l.assertAllRead()
	validate(cfg, l)

	cfg.entries = l.entries
	if len(l.errs) > 0 {
		for _, e := range l.errs {
			log.Printf("[FATAL] config: %s", e)
		}
		cfg.Dump()
		log.Fatalf("[FATAL] config: %d ошибок конфигурации, старт отменён", len(l.errs))
	}
	return cfg
}

func validate(cfg *Config, l *loader) {
	// Пул не дышит. Ноль в pgxpool означает «истёк в момент создания», а не
	// «бесконечно», — та же ловушка, что server_lifetime = 0 в PgBouncer.
	if cfg.PoolMaxConnLifetime <= 0 || cfg.PoolMaxConnIdleTime <= 0 || cfg.PoolHealthCheckPeriod <= 0 {
		l.errf("PG_POOL_MAX_CONN_LIFETIME_SEC/IDLE_TIME_SEC/HEALTH_CHECK_PERIOD_SEC должны быть > 0: " +
			"ноль в pgxpool означает «истекло в момент создания», а не «бесконечно»")
	}
	if cfg.PoolLifetimeJitter != 0 {
		l.errf("PG_POOL_MAX_CONN_LIFETIME_JITTER_SEC должен быть 0: джиттер размазывает пересоздание соединений по окну замера")
	}
	if cfg.PoolMinConns != cfg.PoolMaxConns {
		l.errf("PG_POOL_MIN_CONNS=%d != PG_POOL_MAX_CONNS=%d: пул обязан быть неизменного размера, иначе N не равно min{cR,P}",
			cfg.PoolMinConns, cfg.PoolMaxConns)
	}
	if int(cfg.PoolMaxConns) < cfg.Concurrency {
		l.errf("PG_POOL_MAX_CONNS=%d < WORKER_CONCURRENCY=%d: появится очередь за соединением на стороне Go, и N перестанет равняться c*R",
			cfg.PoolMaxConns, cfg.Concurrency)
	}
	if cfg.Concurrency <= 0 || cfg.QueueCap <= 0 || cfg.DedupCap <= 0 {
		l.errf("WORKER_CONCURRENCY/QUEUE_CAP/DEDUP_CAP должны быть > 0")
	}
	if cfg.KafkaChannelBufferSize < 0 {
		l.errf("KAFKA_CHANNEL_BUFFER_SIZE должен быть >= 0")
	}
	if cfg.KafkaHeartbeatInterval*3 > cfg.KafkaSessionTimeout {
		l.errf("KAFKA_SESSION_TIMEOUT_MS должен быть не меньше трёх KAFKA_HEARTBEAT_INTERVAL_MS")
	}
	if len(cfg.KafkaBrokers) == 0 {
		l.errf("KAFKA_BOOTSTRAP_SERVERS пуст")
	}
}

func buildDSN(host, port, database, user, password, sslMode string) string {
	u := &url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, password),
		Host:   net.JoinHostPort(host, port),
		Path:   "/" + database,
	}
	q := url.Values{}
	q.Set("sslmode", sslMode)
	u.RawQuery = q.Encode()
	return u.String()
}

// Dump печатает эффективную конфигурацию по одной строке на ключ, с источником
// каждого значения. Формат стабильный и отсортированный: строки снимаются из
// лога пода и сверяются с запиненным файлом целью make check-worker-config.
func (c *Config) Dump() {
	entries := make([]configEntry, len(c.entries))
	copy(entries, c.entries)
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })

	log.Printf("[INIT] cfg-begin entries=%d", len(entries))
	for _, e := range entries {
		log.Printf("[INIT] cfg %s=%s (%s)", e.Key, e.Value, e.Source)
	}
	log.Printf("[INIT] cfg-end")
}
