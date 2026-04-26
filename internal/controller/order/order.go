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
	out, err := service.OrderCreate().Create(ctx, model.CreateOrderInput{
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

func (c *ControllerV1) Cancel(ctx context.Context, req *v1.CancelReq) (res *v1.CancelRes, err error) {
	out, err := service.OrderedCancel().Cancel(ctx, model.CancelOrderInput{
		OrderId: req.OrderId,
	})
	if err != nil {
		return nil, err
	}

	return &v1.CancelRes{
		OrderId:          out.OrderId,
		ProductId:        out.ProductId,
		ReleasedQuantity: out.ReleasedQuantity,
		AvailableStock:   out.AvailableStock,
		AlreadyCancelled: out.AlreadyCancelled,
	}, nil
}
