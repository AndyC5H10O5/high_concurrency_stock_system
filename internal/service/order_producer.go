package service

import (
	"context"
	"encoding/json"

	"high_concurrency_stock_system/internal/model"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/os/gtime"
	"github.com/google/uuid"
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
	// 唯一id生成：存在时间开销
	orderNo := "ORD-" + uuid.NewString()

	msg := orderCreateMessage{
		OrderNo:   orderNo,
		UserID:    in.UserId,
		ProductID: in.ProductId,
		Quantity:  in.Quantity,
		CreatedAt: gtime.Now().UnixMilli(),
	}
	msgPayload, err := json.Marshal(msg)
	if err != nil {
		return out, gerror.Wrap(err, "marshal order message failed")
	}

	reserved, err := reserveStockAndStorePendingOrderByLua(ctx, orderNo, in.ProductId, in.Quantity, string(msgPayload))
	if err != nil {
		return out, err
	}
	if !reserved {
		return out, gerror.New("库存不足")
	}

	if publishErr := OrderKafkaProducer().PublishAsync(ctx, msg); publishErr != nil {
		_ = releaseReservedStockAndPendingOrderByLua(ctx, orderNo, in.ProductId, in.Quantity)
		return out, gerror.Wrap(publishErr, "publish order message failed")
	}

	out = CreateOrderAcceptedOutput{
		Accepted: true,
		OrderNo:  orderNo,
		Message:  "已受理（异步）",
	}
	return out, nil
}
