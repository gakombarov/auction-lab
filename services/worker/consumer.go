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

	claimed := 0
	for _, parts := range sess.Claims() {
		claimed += len(parts)
	}
	h.metrics.AssignedPartitions.Set(float64(claimed))

	if !h.rebalanceT.IsZero() {
		dur := time.Since(h.rebalanceT).Seconds()
		h.metrics.RebalanceDuration.Observe(dur)
		log.Printf("[REBALANCE] Assigned %d partitions (gen=%d, member=%s), duration %.3fs",
			claimed, sess.GenerationID(), sess.MemberID(), dur)
		h.rebalanceT = time.Time{}
		return nil
	}

	log.Printf("[REBALANCE] Initial assignment: %d partitions (gen=%d, member=%s)",
		claimed, sess.GenerationID(), sess.MemberID())
	return nil
}

func (h *ConsumerGroupHandler) Cleanup(sarama.ConsumerGroupSession) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.rebalanceT = time.Now()
	h.metrics.AssignedPartitions.Set(0)
	log.Printf("[REBALANCE] Session ended, rebalance started")
	return nil
}

// ConsumeClaim.
//
// Политика офсетов, принятая осознанно и записанная в PROJECT_STATE:
// сообщение помечается по факту ЗАВЕРШЕНИЯ обработки независимо от исхода
// транзакции. Ретраев нет — повтор упавшей ставки исказил бы X и внёс бы
// корреляцию между отказами и нагрузкой, которой нет в модели. Отказы
// полностью учитываются в worker_bids_failed_total.
//
// Пометка идёт из отдельной горутины, чтобы офсет не уезжал вперёд задач,
// стоящих в очереди. sarama продвигает офсет монотонно, поэтому при падении
// пода теряются только незавершённые сообщения между двумя автокоммитами.
// Рестарт пода в окне замера и без того делает арм недействительным (И-13),
// так что потеря здесь ничего дополнительно не портит.
func (h *ConsumerGroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case <-sess.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			h.metrics.MessagesConsumed.Inc()

			var payload BidPayload
			if err := json.Unmarshal(msg.Value, &payload); err != nil {
				h.metrics.BidsFailedTotal.WithLabelValues("json_unmarshal_error").Inc()
				sess.MarkMessage(msg, "")
				continue
			}

			// seq = 0 означает, что шлюз не проставил номер, и дедупликатор
			// для этого сообщения выключен. Молчаливое выключение детектора
			// неотличимо от его отсутствия, поэтому оно считается.
			if payload.Seq == 0 {
				h.metrics.SeqMissingTotal.Inc()
			} else if h.dedup.CheckAndMark(payload.Seq) {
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
	// ChannelBufferSize задан НА ПАРТИЦИЮ: при 64 партициях дефолтные 256
	// прячут 16384 сообщения перед ограниченной очередью пула.
	sCfg.ChannelBufferSize = cfg.KafkaChannelBufferSize

	// Кооперативный ребаланс, а не eager sticky. Каждый eager-ребаланс —
	// stop-the-world на всю группу, а политики Б и Н различаются числом
	// событий масштабирования: на eager сравнение политик получает
	// систематическую фору для той, что масштабируется реже. Стратегия
	// stateful, поэтому экземпляр создаётся здесь и не переиспользуется.
	sCfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyCooperativeSticky(),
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
// без перечитывания кода. Формат — тот же `cfg KEY=value (источник)`, что и у
// Config.Dump, чтобы обе части снимались одним grep'ом и сверялись одним
// файлом. Источник здесь всегда derived: значения приходят из Config, чей
// собственный источник уже напечатан выше.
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

	dump := []struct {
		key   string
		value any
	}{
		{"SARAMA_VERSION", sCfg.Version},
		{"SARAMA_GROUP_STRATEGIES", strategies},
		{"SARAMA_INITIAL_OFFSET", initial},
		{"SARAMA_AUTOCOMMIT_ENABLE", sCfg.Consumer.Offsets.AutoCommit.Enable},
		{"SARAMA_AUTOCOMMIT_INTERVAL", sCfg.Consumer.Offsets.AutoCommit.Interval},
		{"SARAMA_MAX_PROCESSING_TIME", sCfg.Consumer.MaxProcessingTime},
		{"SARAMA_MAX_WAIT_TIME", sCfg.Consumer.MaxWaitTime},
		{"SARAMA_SESSION_TIMEOUT", sCfg.Consumer.Group.Session.Timeout},
		{"SARAMA_HEARTBEAT_INTERVAL", sCfg.Consumer.Group.Heartbeat.Interval},
		{"SARAMA_REBALANCE_TIMEOUT", sCfg.Consumer.Group.Rebalance.Timeout},
		{"SARAMA_REBALANCE_RETRY_MAX", sCfg.Consumer.Group.Rebalance.Retry.Max},
		{"SARAMA_REBALANCE_RETRY_BACKOFF", sCfg.Consumer.Group.Rebalance.Retry.Backoff},
		{"SARAMA_CHANNEL_BUFFER_SIZE", sCfg.ChannelBufferSize},
		{"SARAMA_FETCH_MIN", sCfg.Consumer.Fetch.Min},
		{"SARAMA_FETCH_DEFAULT", sCfg.Consumer.Fetch.Default},
		{"SARAMA_FETCH_MAX", sCfg.Consumer.Fetch.Max},
		{"SARAMA_RETURN_ERRORS", sCfg.Consumer.Return.Errors},
		{"SARAMA_METADATA_REFRESH", sCfg.Metadata.RefreshFrequency},
		{"SARAMA_METADATA_FULL", sCfg.Metadata.Full},
	}
	for _, d := range dump {
		log.Printf("[INIT] cfg %s=%v (derived)", d.key, d.value)
	}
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
