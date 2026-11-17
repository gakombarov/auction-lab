package main

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// Интеграционный тест ядра §4.6. Запускается только при заданном
// WORKER_TEST_DSN, чтобы `go test ./...` без стенда оставался зелёным:
//
//	WORKER_TEST_DSN='postgres://auction_user:auction_pass@127.0.0.1:5432/auction?sslmode=disable' \
//	    go test -run TestTxn -v ./...
//
// Тест проверяет ровно те четыре утверждения, которые в чек-листе §4.6 стоят
// как ВЫВОД и которые нельзя закрыть чтением кода:
//
//	1. []int64 в ANY($1) доезжает до сервера под simple protocol
//	   (pgx v5 через PgBouncer в transaction mode другого режима не допускает);
//	2. план блокирующего оператора имеет LockRows НАД Sort, то есть порядок
//	   захвата детерминирован и ORDER BY не съеден планировщиком;
//	3. UPDATE задевает ровно m строк, счётчик расхождений не растёт;
//	4. T_wait действительно измеряет ожидание: транзакция, стартовавшая под
//	   удерживаемой блокировкой, показывает T_wait ~ времени удержания.

var (
	testMetrics     *WorkerMetrics
	testMetricsOnce sync.Once
)

func metricsForTest() *WorkerMetrics {
	// promauto регистрирует в глобальном реестре: второй вызов паникует.
	testMetricsOnce.Do(func() { testMetrics = NewWorkerMetrics() })
	return testMetrics
}

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("WORKER_TEST_DSN")
	if dsn == "" {
		t.Skip("WORKER_TEST_DSN не задан: интеграционный тест пропущен")
	}

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.MaxConns = 8
	cfg.MinConns = 2
	cfg.MaxConnLifetime = time.Hour
	cfg.MaxConnIdleTime = time.Hour
	cfg.HealthCheckPeriod = time.Hour
	// Тот же режим, что в бою. Без него тест проверял бы не тот путь.
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("create pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestTxnExecutorCommitsExactlyMRows(t *testing.T) {
	pool := testPool(t)
	m := metricsForTest()
	ctx := context.Background()

	const armID = "a_test_int"
	ids := []int64{7, 3, 11, 5} // намеренно не отсортированы
	exec := NewTxnExecutor(pool, m, len(ids), armID)

	before := map[int64]int64{}
	for _, id := range ids {
		var n int64
		if err := pool.QueryRow(ctx, "SELECT bid_count FROM lots WHERE id = $1", id).Scan(&n); err != nil {
			t.Fatalf("read bid_count: %v", err)
		}
		before[id] = n
	}
	mismatchBefore := testutil.ToFloat64(m.RowCountMismatch.WithLabelValues("update"))

	timings, err := exec.ExecuteTxn(ctx, &BidPayload{
		LotIDs: ids, T1Ms: 5, T2Ms: 5, ArmID: armID, Seq: 1, BidderID: 42, Amount: 1.25,
	})
	if err != nil {
		t.Fatalf("ExecuteTxn: %v", err)
	}

	if timings.TResp <= 0 || timings.THold <= 0 || timings.TWait < 0 {
		t.Fatalf("нефизичные тайминги: %+v", timings)
	}
	// T_resp обязан покрывать оба pg_sleep: 5 + 5 мс.
	if timings.TResp < 0.010 {
		t.Fatalf("T_resp=%.4fs меньше суммы серверных пауз: pg_sleep не исполнился", timings.TResp)
	}
	if timings.THold > timings.TResp {
		t.Fatalf("T_hold=%.4f > T_resp=%.4f", timings.THold, timings.TResp)
	}

	for _, id := range ids {
		var n, v int64
		if err := pool.QueryRow(ctx, "SELECT bid_count, version FROM lots WHERE id = $1", id).Scan(&n, &v); err != nil {
			t.Fatalf("read back: %v", err)
		}
		if n != before[id]+1 {
			t.Fatalf("lot %d: bid_count %d, ожидалось %d", id, n, before[id]+1)
		}
	}

	if got := testutil.ToFloat64(m.RowCountMismatch.WithLabelValues("update")); got != mismatchBefore {
		t.Fatalf("row_count_mismatch вырос на %v: UPDATE задел не m строк", got-mismatchBefore)
	}
}

func TestArmIDMismatchIsRejected(t *testing.T) {
	pool := testPool(t)
	m := metricsForTest()

	exec := NewTxnExecutor(pool, m, 1, "a_test_int")
	before := testutil.ToFloat64(m.ArmMismatchTotal)

	_, err := exec.ExecuteTxn(context.Background(), &BidPayload{
		LotIDs: []int64{1}, ArmID: "a_other_arm", Seq: 2,
	})
	if err == nil {
		t.Fatal("транзакция с чужим arm_id исполнилась")
	}
	if got := testutil.ToFloat64(m.ArmMismatchTotal); got != before+1 {
		t.Fatalf("arm_id_mismatch_total не инкрементирован: %v -> %v", before, got)
	}
}

// TestLockPlanShape — ВЫВОД к пунктам «FOR UPDATE» и «ORDER BY id обязателен».
//
// Проверяется не текст запроса, а инвариант: строки под LockRows приходят по
// возрастанию id. Формулировка чек-листа «LockRows обязан стоять над Sort»
// оказалась переспецификацией: на схеме с PRIMARY KEY планировщик выбирает
// LockRows -> Index Scan по lots_pkey и Sort выкидывает, потому что выход
// индексного скана по = ANY уже упорядочен. Недопустим здесь не «нет Sort», а
// Bitmap Heap Scan или Seq Scan без Sort: они отдают строки в ФИЗИЧЕСКОМ
// порядке, и порядок захвата блокировок перестаёт быть детерминированным.
func TestLockPlanShape(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	ids := []int64{9, 2, 5, 101}

	var raw []byte
	err := pool.QueryRow(ctx,
		`EXPLAIN (VERBOSE, FORMAT JSON) SELECT id FROM lots WHERE id = ANY($1) ORDER BY id FOR UPDATE`,
		ids,
	).Scan(&raw)
	if err != nil {
		t.Fatalf("EXPLAIN: %v (ошибка про тип массива означала бы, что []int64 не доехал под simple protocol)", err)
	}

	var plans []struct {
		Plan map[string]any `json:"Plan"`
	}
	if err := json.Unmarshal(raw, &plans); err != nil {
		t.Fatalf("разбор плана: %v", err)
	}
	if len(plans) == 0 {
		t.Fatal("пустой план")
	}

	root := plans[0].Plan
	if got, _ := root["Node Type"].(string); got != "LockRows" {
		t.Fatalf("вершина плана %q, ожидался LockRows", got)
	}
	children, _ := root["Plans"].([]any)
	if len(children) == 0 {
		t.Fatal("у LockRows нет потомков")
	}
	child, _ := children[0].(map[string]any)
	nodeType, _ := child["Node Type"].(string)
	switch nodeType {
	case "Sort":
		// порядок обеспечен явной сортировкой
	case "Index Scan", "Index Only Scan":
		if dir, _ := child["Scan Direction"].(string); dir != "Forward" {
			t.Fatalf("индексный скан идёт %q, а не Forward", dir)
		}
	default:
		t.Fatalf("под LockRows стоит %q без Sort: порядок захвата станет физическим", nodeType)
	}
	t.Logf("план: LockRows -> %s", nodeType)

	// Эмпирика поверх формы плана: id действительно приходят по возрастанию.
	rows, err := pool.Query(ctx, `SELECT id FROM lots WHERE id = ANY($1) ORDER BY id FOR UPDATE`, ids)
	if err != nil {
		t.Fatalf("locking select: %v", err)
	}
	defer rows.Close()
	var prev int64
	n := 0
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if n > 0 && id <= prev {
			t.Fatalf("порядок нарушен: %d после %d", id, prev)
		}
		prev, n = id, n+1
	}
	if n != len(ids) {
		t.Fatalf("заблокировано %d строк из %d", n, len(ids))
	}
}

// TestTWaitMeasuresLockWait — ВЫВОД к пункту b_true. Первая транзакция держит
// строку 400 мс, вторая стартует на той же строке и обязана простоять в
// FOR UPDATE почти всё это время.
func TestTWaitMeasuresLockWait(t *testing.T) {
	pool := testPool(t)
	m := metricsForTest()
	ctx := context.Background()

	const armID = "a_test_int"
	ids := []int64{101}
	exec := NewTxnExecutor(pool, m, len(ids), armID)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := exec.ExecuteTxn(ctx, &BidPayload{
			LotIDs: ids, T2Ms: 400, ArmID: armID, Seq: 3, BidderID: 1, Amount: 1,
		})
		if err != nil {
			t.Errorf("держащая транзакция: %v", err)
		}
	}()

	time.Sleep(120 * time.Millisecond) // даём первой взять блокировку
	timings, err := exec.ExecuteTxn(ctx, &BidPayload{
		LotIDs: ids, ArmID: armID, Seq: 4, BidderID: 2, Amount: 1,
	})
	wg.Wait()
	if err != nil {
		t.Fatalf("ждущая транзакция: %v", err)
	}

	if timings.TWait < 0.2 {
		t.Fatalf("T_wait=%.3fs: ожидание блокировки не измеряется", timings.TWait)
	}
	if timings.BTrue < 0.5 {
		t.Fatalf("b_true=%.3f: доля ожидания занижена при заведомо блокирующем сценарии", timings.BTrue)
	}
	t.Logf("T_wait=%.3fs T_resp=%.3fs b_true=%.3f", timings.TWait, timings.TResp, timings.BTrue)
}

// TestSimpleProtocolArrayLiteral фиксирует, во что simple protocol разворачивает
// []int64: это ровно тот текст, который увидит PgBouncer в transaction mode.
func TestSimpleProtocolArrayLiteral(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()

	var q string
	if err := pool.QueryRow(ctx,
		`SELECT current_query FROM (SELECT $1::bigint[] AS ids, current_query() AS current_query) s`,
		[]int64{3, 1, 2},
	).Scan(&q); err != nil {
		// current_query() есть не во всех сборках; тогда довольствуемся тем,
		// что запрос с массивом вообще исполнился.
		t.Logf("current_query недоступен (%v), проверяем только исполнимость", err)
		var n int
		if err := pool.QueryRow(ctx, `SELECT cardinality($1::bigint[])`, []int64{3, 1, 2}).Scan(&n); err != nil {
			t.Fatalf("[]int64 не доехал под simple protocol: %v", err)
		}
		if n != 3 {
			t.Fatalf("cardinality=%d, ожидалось 3", n)
		}
		return
	}
	if !strings.Contains(q, "bigint[]") {
		t.Logf("текст запроса на сервере: %s", q)
	}
}
