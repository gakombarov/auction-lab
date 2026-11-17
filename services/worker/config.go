package main

import (
	"fmt"
	"log"
	"math"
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

	// Режим source=self (§4.6-A). Строковые поля — то, что уходит в лейблы
	// arm_config_info и в дамп как есть; числовые — разобранные копии.
	Source   string
	K        string
	ZipfS    string
	T1Ms     string
	T2Ms     string
	T1Jitter string
	Seed     string

	MNominal    int
	KNum        int32
	ZipfSNum    float64 // 0 при ZipfS = "none"
	T1MsNum     float64
	T2MsNum     float64
	T1JitterNum float64
	SeedNum     int64
	RMaxNum     int

	// Номер пода StatefulSet (вопрос 6 §9). -1 в режиме kafka: там он не нужен,
	// а нулевое значение было бы неотличимо от настоящего пода worker-0.
	PodName    string
	PodOrdinal int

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
	armSeedPattern = regexp.MustCompile(`^[0-9]{1,18}$`)

	// "none" — только у арма с непересекающимися диапазонами: Zipf там не
	// рисуется, и любое число в этом поле было бы выдуманным (И-23).
	armZipfSPattern = regexp.MustCompile(`^(none|[0-9]+(\.[0-9]+)?)$`)
)

// Допуск сверки θ арма с t2/(t1+t2): рендер округляет миллисекунды, а
// расхождение больше этого — уже другой арм, а не округление.
const thetaRenderTol = 0.005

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

func (l *loader) required(key string, pattern *regexp.Regexp) string {
	val, ok := l.lookup(key)
	if !ok {
		l.errf("%s обязателен и не задан", key)
		l.record(key, "<MISSING>", srcEnv)
		return ""
	}
	if pattern != nil && !pattern.MatchString(val) {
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

	cfg.ArmID = l.required("ARM_ID", armIDPattern)
	cfg.M = l.requiredNum("ARM_M", 1, 64)
	cfg.Keff = l.requiredNum("ARM_KEFF", 1, 1e9)
	cfg.Theta = l.requiredNum("ARM_THETA", 0, 100)
	cfg.RMax = l.requiredNum("ARM_R_MAX", 1, 1024)
	cfg.CommitMode = l.required("ARM_COMMIT_MODE", armModePattern)
	cfg.KeyMode = l.required("ARM_KEY_MODE", armModePattern)

	// Все ARM_* обязательны в обоих режимах: на стенде B те же t1, t2, s и
	// семя нужны feeder'у, и арм описывается одним arm.env, а не двумя.
	cfg.Source = l.required("ARM_SOURCE", armModePattern)
	cfg.K = l.requiredNum("ARM_K", 1, 1e7)
	cfg.ZipfS = l.required("ARM_ZIPF_S", armZipfSPattern)
	// t1, t2 рендерятся из arms.yaml: T = t_total_ms, t2 = θ·T, t1 = (1−θ)·T
	// (решение 35). Воркер их не выводит — только сверяет с θ ниже.
	cfg.T1Ms = l.requiredNum("ARM_T1_MS", 0, 10000)
	cfg.T2Ms = l.requiredNum("ARM_T2_MS", 0, 10000)
	// Доля размаха джиттера t1: 0 — выключен, 0.1 даёт U[0,9·t1; 1,1·t1] (§0).
	// Среднее t1 сохраняется при любом значении; больше 0,5 — уже не джиттер,
	// а другая форма распределения работы до блокировки.
	cfg.T1Jitter = l.requiredNum("ARM_T1_JITTER", 0, 0.5)
	// Базовое семя ГСЧ write-set. Перемер на других семенах (урок 6) — смена
	// этого числа, а не кода.
	cfg.Seed = l.required("ARM_SEED", armSeedPattern)

	if m, err := strconv.Atoi(cfg.M); err == nil {
		cfg.MNominal = m
	} else if cfg.M != "" {
		l.errf("ARM_M=%q должен быть целым: он же эталон для RowsAffected", cfg.M)
	}
	cfg.RMaxNum, _ = strconv.Atoi(cfg.RMax)
	if k, err := strconv.Atoi(cfg.K); err == nil {
		cfg.KNum = int32(k)
	} else if cfg.K != "" {
		l.errf("ARM_K=%q должен быть целым", cfg.K)
	}
	cfg.T1MsNum, _ = strconv.ParseFloat(cfg.T1Ms, 64)
	cfg.T2MsNum, _ = strconv.ParseFloat(cfg.T2Ms, 64)
	cfg.T1JitterNum, _ = strconv.ParseFloat(cfg.T1Jitter, 64)
	cfg.SeedNum, _ = strconv.ParseInt(cfg.Seed, 10, 64)
	if cfg.ZipfS != "none" {
		cfg.ZipfSNum, _ = strconv.ParseFloat(cfg.ZipfS, 64)
	}

	switch cfg.KeyMode {
	case "", "random":
	case "lot_id":
		if cfg.Source != "kafka" {
			l.errf("ARM_KEY_MODE=lot_id — ключ Kafka (H7), осмыслен только при ARM_SOURCE=kafka")
		}
	case "disjoint_range":
		if cfg.Source != "self" {
			l.errf("ARM_KEY_MODE=disjoint_range на стенде A привязан к слоту (решение 27) и требует ARM_SOURCE=self; " +
				"на стенде B диапазоны по партициям задаёт feeder (решение 21)")
		}
	default:
		l.errf("ARM_KEY_MODE=%q: допустимы random, lot_id (H7), disjoint_range (гейт)", cfg.KeyMode)
	}
	if cfg.Source != "" && cfg.Source != "kafka" && cfg.Source != "self" {
		l.errf("ARM_SOURCE=%q: допустимы kafka (стенд B) и self (стенд A)", cfg.Source)
	}
	if (cfg.KeyMode == "disjoint_range") != (cfg.ZipfS == "none") {
		l.errf("ARM_ZIPF_S=%q при ARM_KEY_MODE=%q: none ровно тогда, когда диапазоны непересекающиеся", cfg.ZipfS, cfg.KeyMode)
	}
	if cfg.ZipfS != "none" && cfg.ZipfS != "" && cfg.ZipfSNum <= 0 {
		l.errf("ARM_ZIPF_S=%q должен быть > 0: pkg/zipf иначе не строит распределение", cfg.ZipfS)
	}
	if theta, err := strconv.ParseFloat(cfg.Theta, 64); err == nil && cfg.T1MsNum+cfg.T2MsNum > 0 {
		if got := cfg.T2MsNum / (cfg.T1MsNum + cfg.T2MsNum); math.Abs(got-theta) > thetaRenderTol {
			l.errf("ARM_T2_MS/(ARM_T1_MS+ARM_T2_MS) = %.4f ≠ ARM_THETA = %s: t1, t2 отрендерены не от этого арма", got, cfg.Theta)
		}
	}

	// POD_NAME — не ARM_*: под assertAllRead не попадает, обязателен только
	// для self. Читается всегда, чтобы в дампе было видно, на каком поде снят.
	cfg.PodName = l.str("POD_NAME", "")
	cfg.PodOrdinal = -1
	if cfg.Source == "self" {
		if r, err := parsePodOrdinal(cfg.PodName); err != nil {
			l.errf("POD_NAME=%q: %v — диапазон слота r·c+i считать не от чего (решение 27)", cfg.PodName, err)
		} else if r >= cfg.RMaxNum {
			l.errf("POD_NAME=%q: номер %d ≥ ARM_R_MAX=%d — слотов этого пода нет в lot_ranges", cfg.PodName, r, cfg.RMaxNum)
		} else {
			cfg.PodOrdinal = r
		}
	}
	l.derived("POD_ORDINAL", strconv.Itoa(cfg.PodOrdinal))

	pgHost := l.str("PG_HOST", "pgbouncer")
	pgPort := l.str("PG_PORT", "6432")
	pgDatabase := l.str("PG_DATABASE", "auction")
	pgUser := l.str("PG_USER", "auction_user")
	pgSSLMode := l.str("PG_SSLMODE", "disable")
	pgPassword := l.secret("PG_PASSWORD")

	cfg.DatabaseDSN = buildDSN(pgHost, pgPort, pgDatabase, pgUser, pgPassword, pgSSLMode)
	cfg.DatabaseDSNRedacted = fmt.Sprintf("postgres://%s:***@%s/%s?sslmode=%s",
		pgUser, net.JoinHostPort(pgHost, pgPort), pgDatabase, pgSSLMode)
	l.derived("DATABASE_DSN", cfg.DatabaseDSNRedacted)

	cfg.PoolMinConns = int32(l.intVal("PG_POOL_MIN_CONNS", 24))
	cfg.PoolMaxConns = int32(l.intVal("PG_POOL_MAX_CONNS", 24))
	cfg.PoolMaxConnLifetime = l.durVal("PG_POOL_MAX_CONN_LIFETIME_SEC", time.Second, 86400*time.Second)
	cfg.PoolMaxConnIdleTime = l.durVal("PG_POOL_MAX_CONN_IDLE_TIME_SEC", time.Second, 86400*time.Second)
	cfg.PoolHealthCheckPeriod = l.durVal("PG_POOL_HEALTH_CHECK_PERIOD_SEC", time.Second, 86400*time.Second)
	cfg.PoolLifetimeJitter = l.durVal("PG_POOL_MAX_CONN_LIFETIME_JITTER_SEC", time.Second, 0)
	cfg.PoolWarmupTimeout = l.durVal("POOL_WARMUP_TIMEOUT_MS", time.Millisecond, 300*time.Second)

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
	cfg.KafkaChannelBufferSize = l.intVal("KAFKA_CHANNEL_BUFFER_SIZE", 16)
	cfg.KafkaFetchMin = int32(l.intVal("KAFKA_FETCH_MIN_BYTES", 1))
	cfg.KafkaFetchDefault = int32(l.intVal("KAFKA_FETCH_DEFAULT_BYTES", 65536))
	cfg.KafkaFetchMax = int32(l.intVal("KAFKA_FETCH_MAX_BYTES", 262144))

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

// parsePodOrdinal достаёт r из имени пода StatefulSet: worker-3 → 3.
//
// TODO(Liskin): реализовать. Решение, а не разбор строки: под Deployment
// называется worker-<hash-шаблона>-<5 символов>, и эти 5 символов бывают
// целиком цифрами (алфавит суффикса — bcdfghjklmnpqrstvwxz2456789). Разбор
// «всё после последнего дефиса» на таком имени вернёт число без ошибки —
// какую защиту даёт проверка r < ARM_R_MAX выше, и почему на неё одну
// полагаться нельзя? Что должно случиться с "worker-01": это под 1 или
// чужое имя? Тесты — TestParsePodOrdinal в selfloop_test.go.
func parsePodOrdinal(name string) (int, error) {
	rest, ok := strings.CutPrefix(name, "worker-")
	if !ok {
		return 0, fmt.Errorf("неверный префикс: %s", name)
	}
	if len(rest) > 1 && rest[0] == '0' {
		return 0, fmt.Errorf("ведущий ноль недопустим: %s", name)
	}
	val, err := strconv.Atoi(rest)
	if err != nil {
		return 0, err
	}
	if val < 0 {
		return 0, fmt.Errorf("отрицательные значения недопустимы: %s", name)
	}
	return val, nil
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
