// =================================================================================
// Manually added for phase-1 business API.
// =================================================================================

package order

import (
	"context"

	"high_concurrency_stock_system/api/order/v1"
)

type IOrderV1 interface {
	Create(ctx context.Context, req *v1.CreateReq) (res *v1.CreateRes, err error)
}
