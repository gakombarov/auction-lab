package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"zipf"
)

// Режим source=self (§4.6-A, решение 24): слот сам рисует write-set и сразу
// открывает следующую транзакцию. Очереди нет — значит нет queue_wait,
// дедупликации и ребаланса внутри окна; N = c·R держится построением, а
// остаток недобора меряется прямо (worker_slot_idle_seconds_total).
//
// Где ломается аналогия с Python: 24 горутины слотов на GOMAXPROCS=1 — не
// 24 потока, а 24 ожидания сети, планировщик Go переключает их сам. И
// rand.Rand не потокобезопасен: у каждого слота свой экземпляр, общий
// потребовал бы мьютекса и сериализовал выборку между слотами.

// lotRange — диапазон слота включительно, как min_lot_id/max_lot_id в lot_ranges.
type lotRange struct {
	lo, hi int64
}

type SelfLoop struct {
	concurrency int
	ordinal     int
	armID       string
	m           int
	t1Ms        float64
	t2Ms        float64
	t1Jitter    float64
	seed        int64

	dist   *zipf.Dist // nil при disjoint_range
	ranges []lotRange // по одному на слот при disjoint_range, иначе nil

	executor *TxnExecutor
	keff     *KeffCounter
	metrics  *WorkerMetrics

	wg       sync.WaitGroup
	ctx      context.Context
	cancel   context.CancelFunc
	quit     chan struct{}
	quitOnce sync.Once
}

// LoadSlotRanges читает диапазоны слотов этого пода из lot_ranges. Формула
// r·c + i здесь намеренно не повторяется: у раскладки один источник —
// 004_seed, и воркер не может с ним разойтись, только не найти строк.
func LoadSlotRanges(ctx context.Context, pool *pgxpool.Pool, ordinal, c, m int) ([]lotRange, error) {
	first := ordinal*c + 1 // worker_id в lot_ranges считается с 1
	last := first + c - 1

	rows, err := pool.Query(ctx,
		"SELECT worker_id, min_lot_id, max_lot_id FROM lot_ranges WHERE worker_id BETWEEN $1 AND $2 ORDER BY worker_id",
		first, last)
	if err != nil {
		return nil, fmt.Errorf("lot_ranges: %w", err)
	}
	// defer — не finally: выполнится при выходе из функции, а не из блока,
	// и на каждом из ранних return ниже соединение вернётся в пул.
	defer rows.Close()

	ranges := make([]lotRange, 0, c)
	for rows.Next() {
		var id int
		var lr lotRange
		if err := rows.Scan(&id, &lr.lo, &lr.hi); err != nil {
			return nil, fmt.Errorf("lot_ranges: %w", err)
		}
		if id != first+len(ranges) {
			return nil, fmt.Errorf("lot_ranges: пропущен worker_id=%d", first+len(ranges))
		}
		if lr.hi-lr.lo+1 < int64(m) {
			return nil, fmt.Errorf("lot_ranges: worker_id=%d шириной %d < m=%d", id, lr.hi-lr.lo+1, m)
		}
		ranges = append(ranges, lr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lot_ranges: %w", err)
	}
	if len(ranges) != c {
		return nil, fmt.Errorf("lot_ranges: для слотов %d…%d найдено %d строк из %d — 004_seed засеян под меньшее R_max·c",
			first, last, len(ranges), c)
	}
	return ranges, nil
}

func NewSelfLoop(cfg *Config, ranges []lotRange, executor *TxnExecutor, keff *KeffCounter, metrics *WorkerMetrics) (*SelfLoop, error) {
	var dist *zipf.Dist
	if cfg.KeyMode != "disjoint_range" {
		// Не `dist, err := ...`: внутри блока := объявил бы новую dist,
		// затенив внешнюю, и наружу ушёл бы nil — без ошибки компиляции.
		d, err := zipf.New(cfg.KNum, cfg.ZipfSNum)
		if err != nil {
			return nil, fmt.Errorf("zipf: %w", err)
		}
		dist = d
	} else if len(ranges) != cfg.Concurrency {
		return nil, fmt.Errorf("disjoint_range: диапазонов %d, слотов %d", len(ranges), cfg.Concurrency)
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &SelfLoop{
		concurrency: cfg.Concurrency,
		ordinal:     cfg.PodOrdinal,
		armID:       cfg.ArmID,
		m:           cfg.MNominal,
		t1Ms:        cfg.T1MsNum,
		t2Ms:        cfg.T2MsNum,
		t1Jitter:    cfg.T1JitterNum,
		seed:        cfg.SeedNum,
		dist:        dist,
		ranges:      ranges,
		executor:    executor,
		keff:        keff,
		metrics:     metrics,
		ctx:         ctx,
		cancel:      cancel,
		quit:        make(chan struct{}),
	}, nil
}

// sampleRange — m различных id из [lo, hi] равномерно, по возрастанию (И-05).
// Распределение внутри диапазона на измерение не влияет: в чужой диапазон
// слот не ходит, конкуренции нет при любом. Ширина ≥ m проверена при загрузке,
// поэтому цикл конечен.
func sampleRange(r *rand.Rand, lr lotRange, m int, dst []int64) []int64 {
	dst = dst[:0]
	width := lr.hi - lr.lo + 1
	for len(dst) < m {
		id := lr.lo + r.Int63n(width)
		if !slices.Contains(dst, id) {
			dst = append(dst, id)
		}
	}
	slices.Sort(dst)
	return dst
}

// slotSeed — семя ГСЧ слота с глобальным номером g = r·c + i.
//
// TODO(Liskin): реализовать. Требования, между которыми выбирать:
// (1) у разных слотов семена различны — совпавшие дают одинаковые write-set'ы
// в одном темпе, слоты конкурируют волной, которой в модели нет (§0), и
// cv(X) этого не обязательно заметит; (2) перезапуск пода с тем же армом
// воспроизводит те же последовательности; (3) смена ARM_SEED даёт другие
// последовательности, а не сдвинутые: при base+g прогон с семенем 43 отдаёт
// слоту 0 последовательность слота 1 прогона с семенем 42 — это ещё «другие
// семена» в смысле урока 6? Что из этого ловит TestSlotSeeds, а что нет?
func slotSeed(base int64, g int) int64 {
	panic("TODO(Liskin): slotSeed")
}

func (s *SelfLoop) Start() {
	for i := 0; i < s.concurrency; i++ {
		s.wg.Add(1)
		// i — аргументом, а не захватом в замыкании: с Go 1.22 переменная
		// цикла своя на итерацию, но аргумент не зависит от версии в go.mod.
		go s.slotLoop(i)
	}
}

func (s *SelfLoop) slotLoop(i int) {
	defer s.wg.Done()

	g := s.ordinal*s.concurrency + i
	rng := rand.New(rand.NewSource(slotSeed(s.seed, g)))

	// Буферы живут всё время слота. payload.LotIDs переписывается каждой
	// итерацией, и это безопасно только потому, что ни ExecuteTxn (копирует
	// в sortedIDs), ни KeffCounter.Observe (читает и отпускает) срез не
	// удерживают. Удержи его кто-то — следующая итерация молча переписала бы
	// чужие данные через общий бэкинг-массив.
	set32 := make([]int32, 0, s.m)
	payload := &BidPayload{
		LotIDs:   make([]int64, 0, s.m),
		ArmID:    s.armID,
		T2Ms:     s.t2Ms,
		BidderID: int64(g + 1),
		Amount:   1,
	}

	var lr lotRange
	if s.ranges != nil {
		lr = s.ranges[i]
		log.Printf("[SELF] slot r=%d i=%d g=%d range=[%d,%d]", s.ordinal, i, g, lr.lo, lr.hi)
	}

	prev := time.Now()
	for {
		select {
		case <-s.quit:
			return
		case <-s.ctx.Done():
			return
		default:
		}

		if s.dist != nil {
			got, err := s.dist.SampleSet(rng, s.m, set32)
			if err != nil {
				// Простой копится в prev и попадёт в следующую итерацию.
				s.metrics.BidsFailedTotal.WithLabelValues("sample_error").Inc()
				continue
			}
			set32 = got
			payload.LotIDs = payload.LotIDs[:0]
			for _, id := range set32 {
				payload.LotIDs = append(payload.LotIDs, int64(id))
			}
		} else {
			payload.LotIDs = sampleRange(rng, lr, s.m, payload.LotIDs)
		}

		// TODO(Liskin): джиттер t1, U[(1−j)·t1; (1+j)·t1] при j = s.t1Jitter.
		// Решение — откуда u. Из rng слота: включение флага сдвигает всю
		// последовательность write-set'ов, и арм с джиттером перестаёт быть
		// «тем же армом плюс джиттер» — значит, сравнение до/после на гейте
		// меряет два изменения сразу. Из отдельного ГСЧ: откуда его семя и
		// почему оно не совпадёт ни с одним slotSeed. Где его создать, чтобы
		// не аллоцировать на итерацию?
		if s.t1Jitter > 0 {
			panic("TODO(Liskin): джиттер t1 не реализован, а ARM_T1_JITTER > 0")
		}
		payload.T1Ms = s.t1Ms

		s.metrics.TxnStartedTotal.Inc()
		timings, err := s.executor.ExecuteTxn(s.ctx, payload)
		now := time.Now()

		// Простой слота — всё, что вне [BEGIN done, COMMIT done]: выборка,
		// Acquire, круг BEGIN через PgBouncer, у неудачной транзакции — она
		// вся. Считается от прошлого now, а не от начала итерации, чтобы в
		// сумму попал и сам переход. Вычитание — в Duration, не во float:
		// Counter.Add паникует на отрицательном, а разность монотонных
		// отметок в наносекундах отрицательной не бывает.
		busy := time.Duration(0)
		if err == nil {
			busy = timings.TCommitDone.Sub(timings.TBeginDone)
			s.keff.Observe(payload.LotIDs)
		}
		s.metrics.SlotIdleSeconds.Add((now.Sub(prev) - busy).Seconds())
		prev = now

		if err != nil {
			// TODO(Liskin): политика после отказа. Ретрая нет (И-06): отказ
			// уже посчитан в bids_failed_total внутри ExecuteTxn, слот берёт
			// следующий write-set. Вопрос в другом: при упавшем PgBouncer
			// ExecuteTxn возвращается за микросекунды, и 24 слота крутят
			// пустой цикл на квоте 250m. Что тогда видно в метриках и логе, и
			// успеет ли ответить /metrics? Пауза после отказа уменьшает N, но
			// арм с отказами всё равно недействителен — что важнее сохранить:
			// N или наблюдаемость? Отмена контекста при остановке тоже
			// приходит сюда ошибкой — её отличать?
			continue
		}
	}
}

func (s *SelfLoop) Stop(drainTimeout time.Duration) {
	s.quitOnce.Do(func() { close(s.quit) })

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Printf("[SHUTDOWN] Self loop drained gracefully")
	case <-time.After(drainTimeout):
		log.Printf("[SHUTDOWN] Drain timeout %v exceeded, aborting in-flight transactions", drainTimeout)
		s.cancel()
		<-done
	}
}
