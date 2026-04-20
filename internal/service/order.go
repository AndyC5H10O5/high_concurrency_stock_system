package service

import (
	"context"

	"high_concurrency_stock_system/internal/model"
)

type IOrder interface {
	Create(ctx context.Context, in model.CreateOrderInput) (out model.CreateOrderOutput, err error)
}

var localOrder IOrder

func Order() IOrder {
	if localOrder == nil {
		panic("implement not found for interface IOrder, forgot register?")
	}
	return localOrder
}

func RegisterOrder(i IOrder) {
	localOrder = i
}
