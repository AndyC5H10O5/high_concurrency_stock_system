package stock

import (
	"context"

	"high_concurrency_stock_system/api/stock/v1"
)

type IStockV1 interface {
	Add(ctx context.Context, req *v1.AddReq) (res *v1.AddRes, err error)
}
