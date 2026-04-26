package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"high_concurrency_stock_system/internal/dao"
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
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		GroupID:        cfg.GroupID,
		Topic:          cfg.Topic,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0,
	})
	defer reader.Close()

	g.Log().Infof(ctx, "order consumer started, brokers=%v, topic=%s, group=%s", cfg.Brokers, cfg.Topic, cfg.GroupID)

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			g.Log().Errorf(ctx, "fetch kafka message failed: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		processErr := s.processOrderCreateMessage(ctx, msg.Value)
		if processErr != nil {
			g.Log().Errorf(ctx, "process order message failed: %v", processErr)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		if commitErr := reader.CommitMessages(ctx, msg); commitErr != nil {
			g.Log().Errorf(ctx, "commit kafka message failed: %v", commitErr)
		}
	}
}

func (s *sOrderConsumer) processOrderCreateMessage(ctx context.Context, payload []byte) error {
	var msg orderCreateMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return gerror.Wrap(err, "unmarshal order message failed")
	}

	if msg.OrderNo == "" || msg.ProductID <= 0 || msg.UserID <= 0 || msg.Quantity <= 0 {
		return gerror.New("invalid order message payload")
	}

	stockColumns := dao.Stock.Columns()
	orderColumns := dao.Orders.Columns()

	return g.DB().Transaction(ctx, func(ctx context.Context, tx gdb.TX) error {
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
}
