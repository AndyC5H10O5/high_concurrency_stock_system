package service

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"high_concurrency_stock_system/internal/model"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/segmentio/kafka-go"
)

type IOrderKafkaProducer interface {
	Start(ctx context.Context) error
	PublishAsync(ctx context.Context, msg model.OrderCreateMessage) error
	Stop(ctx context.Context)
}

type sOrderKafkaProducer struct {
	mu      sync.RWMutex
	started bool

	cfg    orderKafkaConfig
	writer *kafka.Writer
}

func init() {
	RegisterOrderKafkaProducer(NewOrderKafkaProducer())
}

func NewOrderKafkaProducer() *sOrderKafkaProducer {
	return &sOrderKafkaProducer{}
}

func RegisterOrderKafkaProducer(i IOrderKafkaProducer) {
	localOrderKafkaProducer = i
}

var localOrderKafkaProducer IOrderKafkaProducer

func OrderKafkaProducer() IOrderKafkaProducer {
	if localOrderKafkaProducer == nil {
		panic("implement not found for interface IOrderKafkaProducer, forgot register?")
	}
	return localOrderKafkaProducer
}

func (s *sOrderKafkaProducer) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return nil
	}

	s.cfg = getOrderKafkaConfig(ctx)
	s.writer = &kafka.Writer{
		Addr:         kafka.TCP(s.cfg.Brokers...),
		Topic:        s.cfg.Topic,
		RequiredAcks: kafka.RequireOne,
		Balancer:     &kafka.Hash{},
		Async:        true,
		Completion:   s.handleCompletion,
	}
	s.started = true
	g.Log().Infof(ctx, "order kafka async producer started, topic=%s brokers=%v", s.cfg.Topic, s.cfg.Brokers)
	return nil
}

func (s *sOrderKafkaProducer) PublishAsync(ctx context.Context, msg model.OrderCreateMessage) error {
	s.mu.RLock()
	started := s.started
	writer := s.writer
	s.mu.RUnlock()

	if !started || writer == nil {
		return gerror.New("kafka 异步生产者未启动")
	}

	payload, err := json.Marshal(msg)
	if err != nil {
		return gerror.Wrap(err, "marshal order message failed")
	}

	writeErr := writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(msg.OrderNo),
		Value: payload,
		Time:  time.Now(),
	})
	if writeErr != nil {
		return gerror.Wrap(writeErr, "write kafka message failed")
	}
	return nil
}

func (s *sOrderKafkaProducer) Stop(ctx context.Context) {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return
	}
	writer := s.writer
	s.started = false
	s.writer = nil
	s.mu.Unlock()

	if writer != nil {
		if err := writer.Close(); err != nil {
			g.Log().Error(ctx, err)
			return
		}
	}
	g.Log().Info(ctx, "order kafka async producer stopped")
}

func (s *sOrderKafkaProducer) handleCompletion(messages []kafka.Message, err error) {
	if err == nil || len(messages) == 0 {
		return
	}

	g.Log().Errorf(context.Background(), "async publish order message failed: err=%v count=%d", err, len(messages))
	for _, message := range messages {
		var orderMsg model.OrderCreateMessage
		if unmarshalErr := json.Unmarshal(message.Value, &orderMsg); unmarshalErr != nil {
			g.Log().Errorf(context.Background(), "async rollback skipped, unmarshal payload failed: key=%s err=%v", string(message.Key), unmarshalErr)
			continue
		}
		rollbackCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		releaseErr := releaseReservedStockAndPendingOrderByLua(rollbackCtx, orderMsg.OrderNo, orderMsg.ProductID, orderMsg.Quantity)
		cancel()
		if releaseErr != nil {
			g.Log().Errorf(
				context.Background(),
				"async rollback redis failed, orderNo=%s productId=%d quantity=%d err=%v",
				orderMsg.OrderNo,
				orderMsg.ProductID,
				orderMsg.Quantity,
				releaseErr,
			)
			continue
		}
		g.Log().Warningf(context.Background(), "async publish failed and redis stock rolled back, orderNo=%s", orderMsg.OrderNo)
	}
}
