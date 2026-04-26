package service

import (
	"context"
	"encoding/json"
	"time"

	"high_concurrency_stock_system/internal/model"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/segmentio/kafka-go"
)

type CreateOrderAcceptedOutput struct {
	Accepted bool
	OrderNo  string
	Message  string
}

type orderCreateMessage struct {
	OrderNo   string `json:"orderNo"`
	UserID    int64  `json:"userId"`
	ProductID int64  `json:"productId"`
	Quantity  int64  `json:"quantity"`
	CreatedAt int64  `json:"createdAt"`
}

type IOrderProducer interface {
	Create(ctx context.Context, in model.CreateOrderInput) (out CreateOrderAcceptedOutput, err error)
}

type sOrderProducer struct{}

func init() {
	RegisterOrderProducer(NewOrderProducer())
}

func NewOrderProducer() *sOrderProducer {
	return &sOrderProducer{}
}

func RegisterOrderProducer(i IOrderProducer) {
	localOrderProducer = i
}

var localOrderProducer IOrderProducer

func OrderProducer() IOrderProducer {
	if localOrderProducer == nil {
		panic("implement not found for interface IOrderProducer, forgot register?")
	}
	return localOrderProducer
}

func (s *sOrderProducer) Create(ctx context.Context, in model.CreateOrderInput) (out CreateOrderAcceptedOutput, err error) {
	orderNo := generateOrderNo()

	reserved, err := reserveStockByLua(ctx, in.ProductId, in.Quantity)
	if err != nil {
		return out, err
	}
	if !reserved {
		return out, gerror.New("库存不足")
	}

	msgBody, err := json.Marshal(orderCreateMessage{
		OrderNo:   orderNo,
		UserID:    in.UserId,
		ProductID: in.ProductId,
		Quantity:  in.Quantity,
		CreatedAt: time.Now().UnixMilli(),
	})
	if err != nil {
		_ = releaseStockByLua(ctx, in.ProductId, in.Quantity)
		return out, gerror.Wrap(err, "marshal order message failed")
	}

	cfg := getOrderKafkaConfig(ctx)
	writer := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.Topic,
		RequiredAcks: kafka.RequireAll,
		Balancer:     &kafka.Hash{},
	}
	defer writer.Close()

	writeErr := writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(orderNo),
		Value: msgBody,
		Time:  time.Now(),
	})
	if writeErr != nil {
		_ = releaseStockByLua(ctx, in.ProductId, in.Quantity)
		return out, gerror.Wrap(writeErr, "publish order message failed")
	}

	out = CreateOrderAcceptedOutput{
		Accepted: true,
		OrderNo:  orderNo,
		Message:  "已受理（异步）",
	}
	return out, nil
}
