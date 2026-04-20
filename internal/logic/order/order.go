package order

import (
	"context"
	"fmt"

	"high_concurrency_stock_system/internal/model"
	"high_concurrency_stock_system/internal/service"

	"github.com/gogf/gf/v2/database/gdb"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gtime"
	"github.com/gogf/gf/v2/util/gconv"
	"github.com/gogf/gf/v2/util/grand"
)

type sOrder struct{}

func New() *sOrder {
	return &sOrder{}
}

func init() {
	service.RegisterOrder(New())
}

func (s *sOrder) Create(ctx context.Context, in model.CreateOrderInput) (out model.CreateOrderOutput, err error) {
	orderNo := fmt.Sprintf("ORD%d%04d", gtime.Now().TimestampMilli(), grand.N(0, 10000))

	err = g.DB().Transaction(ctx, func(ctx context.Context, tx gdb.TX) error {
		updateResult, execErr := tx.Ctx(ctx).Exec(
			"UPDATE stock SET available_stock = available_stock - ?, version = version + 1, update_time = NOW() WHERE product_id = ? AND available_stock >= ?",
			in.Quantity,
			in.ProductId,
			in.Quantity,
		)
		if execErr != nil {
			return execErr
		}

		affectedRows, affectedErr := updateResult.RowsAffected()
		if affectedErr != nil {
			return affectedErr
		}
		if affectedRows == 0 {
			return gerror.New("库存不足")
		}

		orderID, insertErr := tx.Model("orders").Ctx(ctx).Data(g.Map{
			"order_no":   orderNo,
			"user_id":    in.UserId,
			"product_id": in.ProductId,
			"quantity":   in.Quantity,
			"status":     1,
		}).InsertAndGetId()
		if insertErr != nil {
			return insertErr
		}

		remainingValue, valueErr := tx.Model("stock").Ctx(ctx).Where("product_id", in.ProductId).Value("available_stock")
		if valueErr != nil {
			return valueErr
		}

		out = model.CreateOrderOutput{
			OrderId:        orderID,
			OrderNo:        orderNo,
			ProductId:      in.ProductId,
			Quantity:       in.Quantity,
			RemainingStock: gconv.Int64(remainingValue),
		}
		return nil
	})

	return out, err
}
