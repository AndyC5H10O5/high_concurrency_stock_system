// =================================================================================
// Manually added for phase-1 business API.
// =================================================================================

package order

import (
	"context"

	"high_concurrency_stock_system/api/order/v1"
)

// 定义接口，controller中实现

type IOrderV1 interface {
	Create(ctx context.Context, req *v1.CreateReq) (res *v1.CreateRes, err error)
	Cancel(ctx context.Context, req *v1.CancelReq) (res *v1.CancelRes, err error)
}
