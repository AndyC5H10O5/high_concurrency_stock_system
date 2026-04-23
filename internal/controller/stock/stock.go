package stock

import (
	"context"

	"high_concurrency_stock_system/api/stock"
	"high_concurrency_stock_system/api/stock/v1"
	"high_concurrency_stock_system/internal/service"
)

type ControllerV1 struct{}

func NewV1() stock.IStockV1 {
	return &ControllerV1{}
}

func (c *ControllerV1) Add(ctx context.Context, req *v1.AddReq) (res *v1.AddRes, err error) {
	out, err := service.Stock().Add(ctx, service.AddStockInput{
		ProductId: req.ProductId,
		Quantity:  req.Quantity,
	})
	if err != nil {
		return nil, err
	}

	return &v1.AddRes{
		ProductId:      out.ProductId,
		AddedQuantity:  out.AddedQuantity,
		AvailableStock: out.AvailableStock,
	}, nil
}

func (c *ControllerV1) Set(ctx context.Context, req *v1.SetReq) (res *v1.SetRes, err error) {
	out, err := service.Stock().Set(ctx, service.SetStockInput{
		ProductId: req.ProductId,
		Quantity:  req.Quantity,
	})
	if err != nil {
		return nil, err
	}

	return &v1.SetRes{
		ProductId:      out.ProductId,
		AvailableStock: out.AvailableStock,
	}, nil
}
