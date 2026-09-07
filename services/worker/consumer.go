package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

type ConsumerGroupHandler struct {
	pool       *WorkerPool
	dedup      *SeqDeduplicator
	metrics    *WorkerMetrics
	rebalanceT time.Time
	mu         sync.Mutex
}

func NewConsumerGroupHandler(pool *WorkerPool, dedup *SeqDeduplicator, metrics *WorkerMetrics) *ConsumerGroupHandler {
	return &ConsumerGroupHandler{
		pool:    pool,
		dedup:   dedup,
		metrics: metrics,
	}
}

func (h *ConsumerGroupHandler) Setup(sess sarama.ConsumerGroupSession) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	if !h.rebalanceT.IsZero() {
		dur := time.Since(h.rebalanceT).Seconds()
		h.metrics.RebalanceDuration.Observe(dur)
		log.Printf("[REBALANCE] Assigned partitions: %v, duration %.3fs", sess.Claims(), dur)
		h.rebalanceT = time.Time{}
	}
	return nil
}

func (h *ConsumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.rebalanceT = time.Now()
	log.Printf("[REBALANCE] Partitions revoked, rebalance started")
	return nil
}

// ConsumeClaim.
//
// Политика офсетов, принятая осознанно и подлежащая записи в PROJECT_STATE:
// сообщение помечается по факту ЗАВЕРШЕНИЯ обработки независимо от исхода
// транзакции. Ретраев нет — повтор упавшей ставки исказил бы X и внёс бы
// корреляцию между отказами и нагрузкой, которой нет в модели. Отказы
// полностью учитываются в worker_bids_failed_total.
//
// Пометка идёт из отдельной горутины, чтобы офсет не уезжал вперёд задач,
// стоящих в очереди. sarama продвигает офсет монотонно, поэтому при падении
// пода теряются только незавершённые сообщения между двумя автокоммитами.
func (h *ConsumerGroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case <-sess.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			var payload BidPayload
			if err := json.Unmarshal(msg.Value, &payload); err != nil {
				h.metrics.BidsFailedTotal.WithLabelValues("json_unmarshal_error").Inc()
				sess.MarkMessage(msg, "")
				continue
			}

			if h.dedup.CheckAndMark(payload.Seq) {
				sess.MarkMessage(msg, "")
				continue
			}

			task, err := h.pool.Submit(sess.Context(), &payload)
			if err != nil {
				return err
			}

			go func(m *sarama.ConsumerMessage, t *WorkerTask) {
				select {
				case <-t.Done:
					if sess.Context().Err() == nil {
						sess.MarkMessage(m, "")
					}
				case <-sess.Context().Done():
					return
				}
			}(msg, task)
		}
	}
}

type KafkaConsumer struct {
	group   sarama.ConsumerGroup
	topic   string
	handler *ConsumerGroupHandler
	metrics *WorkerMetrics
}

func NewKafkaConsumer(cfg *Config, pool *WorkerPool, dedup *SeqDeduplicator, metrics *WorkerMetrics) (*KafkaConsumer, error) {
	sCfg := sarama.NewConfig()
	sCfg.Version = sarama.V3_6_0_0
	sCfg.ChannelBufferSize = cfg.KafkaChannelBufferSize

	sCfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategySticky(),
	}
	sCfg.Consumer.Offsets.Initial = sarama.OffsetNewest
	sCfg.Consumer.Offsets.AutoCommit.Enable = true
	sCfg.Consumer.Offsets.AutoCommit.Interval = cfg.CommitInterval

	// Хартбиты в sarama живут в отдельной горутине, поэтому блокировка
	// ConsumeClaim под backpressure сессию не рвёт. Превышение
	// MaxProcessingTime лишь снимает партицию с фетча и перерегистрирует её —
	// дефолтные 100 мс дают постоянную болтанку на фоне транзакций в десятки мс.
	sCfg.Consumer.MaxProcessingTime = cfg.KafkaMaxProcessingTime
	sCfg.Consumer.MaxWaitTime = cfg.KafkaMaxWaitTime
	sCfg.Consumer.Fetch.Min = cfg.KafkaFetchMin
	sCfg.Consumer.Fetch.Default = cfg.KafkaFetchDefault
	sCfg.Consumer.Fetch.Max = cfg.KafkaFetchMax

	sCfg.Consumer.Group.Session.Timeout = cfg.KafkaSessionTimeout
	sCfg.Consumer.Group.Heartbeat.Interval = cfg.KafkaHeartbeatInterval
	sCfg.Consumer.Group.Rebalance.Timeout = cfg.KafkaRebalanceTimeout

	sCfg.Consumer.Return.Errors = true

	logSaramaConfig(sCfg)

	group, err := sarama.NewConsumerGroup(cfg.KafkaBrokers, cfg.KafkaGroup, sCfg)
	if err != nil {
		return nil, fmt.Errorf("create consumer group: %w", err)
	}

	return &KafkaConsumer{
		group:   group,
		topic:   cfg.KafkaTopic,
		handler: NewConsumerGroupHandler(pool, dedup, metrics),
		metrics: metrics,
	}, nil
}

// logSaramaConfig дампит ЭФФЕКТИВНЫЕ значения, прочитанные из объекта конфига.
// Литералов в этой функции быть не должно: смысл дампа в том, что ему верят
// без перечитывания кода.
func logSaramaConfig(sCfg *sarama.Config) {
	strategies := make([]string, 0, len(sCfg.Consumer.Group.Rebalance.GroupStrategies))
	for _, s := range sCfg.Consumer.Group.Rebalance.GroupStrategies {
		strategies = append(strategies, s.Name())
	}

	initial := "custom"
	switch sCfg.Consumer.Offsets.Initial {
	case sarama.OffsetNewest:
		initial = "newest"
	case sarama.OffsetOldest:
		initial = "oldest"
	}

	log.Printf("[INIT] Sarama Config: Version=%s, Strategies=%v, InitialOffset=%s, AutoCommit=%v/%v, "+
		"MaxProcessingTime=%v, MaxWaitTime=%v, SessionTimeout=%v, HeartbeatInterval=%v, RebalanceTimeout=%v, "+
		"ChannelBufferSize=%d, FetchMin=%d, FetchDefault=%d, FetchMax=%d, ReturnErrors=%v",
		sCfg.Version, strategies, initial,
		sCfg.Consumer.Offsets.AutoCommit.Enable, sCfg.Consumer.Offsets.AutoCommit.Interval,
		sCfg.Consumer.MaxProcessingTime, sCfg.Consumer.MaxWaitTime,
		sCfg.Consumer.Group.Session.Timeout, sCfg.Consumer.Group.Heartbeat.Interval,
		sCfg.Consumer.Group.Rebalance.Timeout,
		sCfg.ChannelBufferSize, sCfg.Consumer.Fetch.Min, sCfg.Consumer.Fetch.Default, sCfg.Consumer.Fetch.Max,
		sCfg.Consumer.Return.Errors)
}

func (kc *KafkaConsumer) Run(ctx context.Context) error {
	go func() {
		for err := range kc.group.Errors() {
			kc.metrics.KafkaErrorsTotal.Inc()
			log.Printf("[ERROR] Consumer group error: %v", err)
		}
	}()

	topics := []string{kc.topic}
	for {
		if err := kc.group.Consume(ctx, topics, kc.handler); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("[ERROR] Consume returned: %v", err)
			time.Sleep(500 * time.Millisecond)
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

func (kc *KafkaConsumer) Close() error {
	return kc.group.Close()
}
