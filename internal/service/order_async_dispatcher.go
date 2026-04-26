package service

import (
	"context"
	"sync"
	"time"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/segmentio/kafka-go"
)

type orderAsyncTask struct {
	OrderNo   string
	ProductID int64
	Quantity  int64
	Payload   []byte
}

type IOrderAsyncDispatcher interface {
	Start(ctx context.Context) error
	Enqueue(task orderAsyncTask) error
	Stop(ctx context.Context)
}

type sOrderAsyncDispatcher struct {
	mu      sync.RWMutex
	started bool

	cfg    orderKafkaConfig
	writer *kafka.Writer

	taskCh chan orderAsyncTask
	stopCh chan struct{}
	doneCh chan struct{}
}

func init() {
	RegisterOrderAsyncDispatcher(NewOrderAsyncDispatcher())
}

func NewOrderAsyncDispatcher() *sOrderAsyncDispatcher {
	return &sOrderAsyncDispatcher{}
}

func RegisterOrderAsyncDispatcher(i IOrderAsyncDispatcher) {
	localOrderAsyncDispatcher = i
}

var localOrderAsyncDispatcher IOrderAsyncDispatcher

func OrderAsyncDispatcher() IOrderAsyncDispatcher {
	if localOrderAsyncDispatcher == nil {
		panic("implement not found for interface IOrderAsyncDispatcher, forgot register?")
	}
	return localOrderAsyncDispatcher
}

func (s *sOrderAsyncDispatcher) Start(ctx context.Context) error {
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
		BatchSize:    s.cfg.BatchSize,
		BatchTimeout: s.cfg.BatchTimeout,
		Async:        false,
	}
	s.taskCh = make(chan orderAsyncTask, s.cfg.QueueSize)
	s.stopCh = make(chan struct{})
	s.doneCh = make(chan struct{})
	s.started = true

	go s.runDispatcherLoop()
	g.Log().Infof(ctx, "order async dispatcher started, queueSize=%d batchSize=%d batchTimeout=%s maxRetry=%d", s.cfg.QueueSize, s.cfg.BatchSize, s.cfg.BatchTimeout, s.cfg.MaxRetry)
	return nil
}

func (s *sOrderAsyncDispatcher) Enqueue(task orderAsyncTask) error {
	s.mu.RLock()
	started := s.started
	taskCh := s.taskCh
	s.mu.RUnlock()

	if !started {
		return gerror.New("异步发送器未启动")
	}

	select {
	case taskCh <- task:
		return nil
	default:
		return gerror.New("系统繁忙，请重试")
	}
}

func (s *sOrderAsyncDispatcher) Stop(ctx context.Context) {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return
	}
	stopCh := s.stopCh
	doneCh := s.doneCh
	writer := s.writer
	s.started = false
	s.mu.Unlock()

	close(stopCh)

	select {
	case <-doneCh:
	case <-ctx.Done():
		g.Log().Warning(ctx, "order async dispatcher stop timeout")
	}

	if writer != nil {
		if err := writer.Close(); err != nil {
			g.Log().Error(ctx, err)
		}
	}
}

func (s *sOrderAsyncDispatcher) runDispatcherLoop() {
	defer close(s.doneCh)

	ticker := time.NewTicker(s.cfg.BatchTimeout)
	defer ticker.Stop()

	buffer := make([]orderAsyncTask, 0, s.cfg.BatchSize)
	flush := func() {
		if len(buffer) == 0 {
			return
		}
		s.dispatchBatch(buffer)
		buffer = buffer[:0]
	}

	for {
		select {
		case task := <-s.taskCh:
			buffer = append(buffer, task)
			if len(buffer) >= s.cfg.BatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-s.stopCh:
			for {
				select {
				case task := <-s.taskCh:
					buffer = append(buffer, task)
				default:
					flush()
					return
				}
			}
		}
	}
}

func (s *sOrderAsyncDispatcher) dispatchBatch(tasks []orderAsyncTask) {
	if len(tasks) == 0 {
		return
	}

	messages := make([]kafka.Message, 0, len(tasks))
	for _, task := range tasks {
		messages = append(messages, kafka.Message{
			Key:   []byte(task.OrderNo),
			Value: task.Payload,
			Time:  time.Now(),
		})
	}

	var writeErr error
	for attempt := 0; attempt <= s.cfg.MaxRetry; attempt++ {
		writeErr = s.writer.WriteMessages(context.Background(), messages...)
		if writeErr == nil {
			return
		}
		time.Sleep(time.Duration(attempt+1) * 50 * time.Millisecond)
	}

	g.Log().Errorf(context.Background(), "dispatch order batch failed after retry exhausted: err=%v, batchSize=%d", writeErr, len(tasks))
	for _, task := range tasks {
		rollbackCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		releaseErr := releaseStockByLua(rollbackCtx, task.ProductID, task.Quantity)
		cancel()
		if releaseErr != nil {
			g.Log().Errorf(context.Background(), "async rollback redis failed, orderNo=%s productId=%d quantity=%d err=%v", task.OrderNo, task.ProductID, task.Quantity, releaseErr)
		}
	}
}
