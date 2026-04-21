package order

import (
	"context"

	"high_concurrency_stock_system/api/order"
	"high_concurrency_stock_system/api/order/v1"
	"high_concurrency_stock_system/internal/model"
	"high_concurrency_stock_system/internal/service"
)

type ControllerV1 struct{}

func NewV1() order.IOrderV1 {
	return &ControllerV1{}
}

func (c *ControllerV1) Create(ctx context.Context, req *v1.CreateReq) (res *v1.CreateRes, err error) {
	out, err := service.Order().Create(ctx, model.CreateOrderInput{
		UserId:    req.UserId,
		ProductId: req.ProductId,
		Quantity:  req.Quantity,
	})
	if err != nil {
		return nil, err
	}

	return &v1.CreateRes{
		OrderId:        out.OrderId,
		OrderNo:        out.OrderNo,
		ProductId:      out.ProductId,
		Quantity:       out.Quantity,
		RemainingStock: out.RemainingStock,
	}, nil
}
