package service

import (
	"context"
	"fmt"

	"high_concurrency_stock_system/internal/dao"
	"high_concurrency_stock_system/internal/model"
	"high_concurrency_stock_system/internal/model/do"

	"github.com/gogf/gf/v2/database/gdb"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gtime"
	"github.com/gogf/gf/v2/util/gconv"
	"github.com/gogf/gf/v2/util/grand"
)

type IOrder interface {
	Create(ctx context.Context, in model.CreateOrderInput) (out model.CreateOrderOutput, err error)
}

type sOrder struct{}

func NewOrder() *sOrder {
	return &sOrder{}
}

func init() {
	RegisterOrder(NewOrder())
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

func (s *sOrder) Create(ctx context.Context, in model.CreateOrderInput) (out model.CreateOrderOutput, err error) {
	var (
		stockColumns = dao.Stock.Columns()
		orderNo      = fmt.Sprintf("ORD%d%04d", gtime.Now().TimestampMilli(), grand.N(0, 10000))
	)

	err = g.DB().Transaction(ctx, func(ctx context.Context, tx gdb.TX) error {
		updateResult, execErr := tx.Model(dao.Stock.Table()).
			Ctx(ctx).
			WhereGTE(stockColumns.AvailableStock, in.Quantity).
			Where(stockColumns.ProductId, in.ProductId).
			Data(do.Stock{
				AvailableStock: gdb.Raw(fmt.Sprintf("%s - %d", stockColumns.AvailableStock, in.Quantity)),
				Version:        gdb.Raw(fmt.Sprintf("%s + 1", stockColumns.Version)),
				UpdateTime:     gtime.Now(),
			}).
			Update()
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

		orderID, insertErr := tx.Model(dao.Orders.Table()).
			Ctx(ctx).
			Data(do.Orders{
				OrderNo:   orderNo,
				UserId:    in.UserId,
				ProductId: in.ProductId,
				Quantity:  in.Quantity,
				Status:    1,
			}).
			InsertAndGetId()
		if insertErr != nil {
			return insertErr
		}

		remainingValue, valueErr := tx.Model(dao.Stock.Table()).
			Ctx(ctx).
			Where(stockColumns.ProductId, in.ProductId).
			Value(stockColumns.AvailableStock)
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
