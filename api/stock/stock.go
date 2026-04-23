package stock

import (
	"context"

	"high_concurrency_stock_system/api/stock/v1"
)

type IStockV1 interface {
	Add(ctx context.Context, req *v1.AddReq) (res *v1.AddRes, err error)
	Set(ctx context.Context, req *v1.SetReq) (res *v1.SetRes, err error)
}
