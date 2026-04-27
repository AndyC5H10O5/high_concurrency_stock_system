package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"high_concurrency_stock_system/internal/consts"
	"high_concurrency_stock_system/internal/dao"
	"high_concurrency_stock_system/internal/model"
	"high_concurrency_stock_system/internal/model/do"

	"github.com/gogf/gf/v2/database/gdb"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gtime"
	"github.com/segmentio/kafka-go"
)

type IOrderConsumer interface {
	Start(ctx context.Context) error
}

type sOrderConsumer struct{}

func init() {
	RegisterOrderConsumer(NewOrderConsumer())
}

func NewOrderConsumer() *sOrderConsumer {
	return &sOrderConsumer{}
}

func RegisterOrderConsumer(i IOrderConsumer) {
	localOrderConsumer = i
}

var localOrderConsumer IOrderConsumer

func OrderConsumer() IOrderConsumer {
	if localOrderConsumer == nil {
		panic("implement not found for interface IOrderConsumer, forgot register?")
	}
	return localOrderConsumer
}

func (s *sOrderConsumer) Start(ctx context.Context) error {
	cfg := getOrderKafkaConfig(ctx)
	n := cfg.ConsumerConcurrency
	if n <= 0 {
		n = 1
	}

	g.Log().Infof(ctx, "order consumer starting, workers=%d, brokers=%v, topic=%s, group=%s", n, cfg.Brokers, cfg.Topic, cfg.GroupID)

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		workerID := i
		go func() {
			defer wg.Done()
			reader := kafka.NewReader(kafka.ReaderConfig{
				Brokers:        cfg.Brokers,
				GroupID:        cfg.GroupID,
				Topic:          cfg.Topic,
				MinBytes:       1,
				MaxBytes:       10e6,
				CommitInterval: time.Second,
			})
			defer reader.Close()
			s.runOrderConsumerWorker(ctx, cfg, reader, workerID)
		}()
	}
	wg.Wait()
	return nil
}

func (s *sOrderConsumer) runOrderConsumerWorker(ctx context.Context, cfg orderKafkaConfig, reader *kafka.Reader, workerID int) {
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			g.Log().Errorf(ctx, "fetch kafka message failed, worker=%d: %v", workerID, err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		processErr := s.processOrderCreateMessage(ctx, msg.Value)
		if processErr != nil {
			dlqErr := s.publishToDLQ(ctx, cfg, msg, processErr)
			if dlqErr != nil {
				g.Log().Errorf(ctx, "process order message failed, worker=%d, and publish dlq failed: processErr=%v, dlqErr=%v", workerID, processErr, dlqErr)
				time.Sleep(500 * time.Millisecond)
				continue
			}
			g.Log().Warningf(ctx, "process order message failed, worker=%d, moved to dlq: topic=%s partition=%d offset=%d err=%v", workerID, msg.Topic, msg.Partition, msg.Offset, processErr)
			if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
				g.Log().Errorf(ctx, "commit kafka message after dlq failed, worker=%d: %v", workerID, commitErr)
				time.Sleep(500 * time.Millisecond)
				continue
			}
			continue
		}

		if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
			g.Log().Errorf(ctx, "commit kafka message failed, worker=%d: %v", workerID, commitErr)
		}
	}
}

func (s *sOrderConsumer) publishToDLQ(ctx context.Context, cfg orderKafkaConfig, msg kafka.Message, processErr error) error {
	dlqPayload, err := json.Marshal(model.OrderDLQMessage{
		SourceTopic:     msg.Topic,
		SourcePartition: msg.Partition,
		SourceOffset:    msg.Offset,
		SourceKey:       string(msg.Key),
		PayloadBase64:   base64.StdEncoding.EncodeToString(msg.Value),
		ErrorMessage:    processErr.Error(),
		FailedAt:        time.Now().UnixMilli(),
	})
	if err != nil {
		return gerror.Wrap(err, "marshal dlq payload failed")
	}

	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.DLQTopic,
		RequiredAcks: kafka.RequireAll,
		Balancer:     &kafka.Hash{},
	}
	defer writer.Close()

	if writeErr := writer.WriteMessages(ctx, kafka.Message{
		Key:   msg.Key,
		Value: dlqPayload,
		Time:  time.Now(),
	}); writeErr != nil {
		return gerror.Wrap(writeErr, "write dlq message failed")
	}
	return nil
}

func (s *sOrderConsumer) processOrderCreateMessage(ctx context.Context, payload []byte) error {
	var msg model.OrderCreateMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return gerror.Wrap(err, "unmarshal order message failed")
	}

	if msg.OrderNo == "" || msg.ProductID <= 0 || msg.UserID <= 0 || msg.Quantity <= 0 {
		return gerror.New("invalid order message payload")
	}

	stockColumns := dao.Stock.Columns()
	orderColumns := dao.Orders.Columns()

	txErr := g.DB().Transaction(ctx, func(ctx context.Context, tx gdb.TX) error {
		existingCount, countErr := tx.Model(dao.Orders.Table()).
			Ctx(ctx).
			Where(orderColumns.OrderNo, msg.OrderNo).
			Count()
		if countErr != nil {
			return countErr
		}
		if existingCount > 0 {
			return nil
		}

		updateResult, updateErr := tx.Model(dao.Stock.Table()).
			Ctx(ctx).
			Where(stockColumns.ProductId, msg.ProductID).
			WhereGTE(stockColumns.AvailableStock, msg.Quantity).
			Data(do.Stock{
				AvailableStock: gdb.Raw(fmt.Sprintf("%s - %d", stockColumns.AvailableStock, msg.Quantity)),
				Version:        gdb.Raw(fmt.Sprintf("%s + 1", stockColumns.Version)),
				UpdateTime:     gtime.Now(),
			}).
			Update()
		if updateErr != nil {
			return updateErr
		}

		affectedRows, affectedErr := updateResult.RowsAffected()
		if affectedErr != nil {
			return affectedErr
		}
		if affectedRows == 0 {
			return gerror.New("consumer db扣库存失败: 库存不足")
		}

		_, insertErr := tx.Model(dao.Orders.Table()).
			Ctx(ctx).
			Data(do.Orders{
				OrderNo:   msg.OrderNo,
				UserId:    msg.UserID,
				ProductId: msg.ProductID,
				Quantity:  msg.Quantity,
				Status:    1,
			}).
			Insert()
		if insertErr != nil {
			if strings.Contains(insertErr.Error(), "Duplicate entry") {
				return nil
			}
			return insertErr
		}
		return nil
	})
	if txErr != nil {
		return txErr
	}

	if _, delErr := g.Redis().Do(ctx, "DEL", consts.RedisOrderPendingKey(msg.OrderNo)); delErr != nil {
		g.Log().Warningf(ctx, "delete pending order key failed, orderNo=%s err=%v", msg.OrderNo, delErr)
	}
	return nil
}
