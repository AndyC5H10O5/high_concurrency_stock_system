package service

import (
	"context"
	"fmt"

	"high_concurrency_stock_system/internal/dao"
	"high_concurrency_stock_system/internal/model"
	"high_concurrency_stock_system/internal/model/do"
	"high_concurrency_stock_system/internal/model/entity"

	"github.com/gogf/gf/v2/database/gdb"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gtime"
	"github.com/gogf/gf/v2/util/gconv"
)

type IOrderedCancel interface {
	Cancel(ctx context.Context, in model.CancelOrderInput) (out model.CancelOrderOutput, err error)
}

type sOrderedCancel struct{}

func init() {
	RegisterOrderedCancel(NewOrderedCancel())
}

func NewOrderedCancel() *sOrderedCancel {
	return &sOrderedCancel{}
}

func RegisterOrderedCancel(i IOrderedCancel) {
	localOrderedCancel = i
}

var localOrderedCancel IOrderedCancel

func OrderedCancel() IOrderedCancel {
	if localOrderedCancel == nil {
		panic("implement not found for interface IOrderedCancel, forgot register?")
	}
	return localOrderedCancel
}

func (s *sOrderedCancel) Cancel(ctx context.Context, in model.CancelOrderInput) (out model.CancelOrderOutput, err error) {
	var (
		orderColumns = dao.Orders.Columns()
		stockColumns = dao.Stock.Columns()
		orderInfo    entity.Orders
	)

	err = g.DB().Transaction(ctx, func(ctx context.Context, tx gdb.TX) error {
		scanErr := tx.Model(dao.Orders.Table()).
			Ctx(ctx).
			Where(orderColumns.Id, in.OrderId).
			Scan(&orderInfo)
		if scanErr != nil {
			return scanErr
		}
		if orderInfo.Id == 0 {
			return gerror.New("订单不存在")
		}

		if orderInfo.Status == 2 {
			remainingValue, valueErr := tx.Model(dao.Stock.Table()).
				Ctx(ctx).
				Where(stockColumns.ProductId, orderInfo.ProductId).
				Value(stockColumns.AvailableStock)
			if valueErr != nil {
				return valueErr
			}
			out = model.CancelOrderOutput{
				OrderId:          int64(orderInfo.Id),
				ProductId:        orderInfo.ProductId,
				ReleasedQuantity: 0,
				AvailableStock:   gconv.Int64(remainingValue),
				AlreadyCancelled: true,
			}
			return nil
		}

		updateOrderResult, updateOrderErr := tx.Model(dao.Orders.Table()).
			Ctx(ctx).
			Where(orderColumns.Id, orderInfo.Id).
			Where(orderColumns.Status, orderInfo.Status).
			Data(do.Orders{
				Status:     2,
				UpdateTime: gtime.Now(),
			}).
			Update()
		if updateOrderErr != nil {
			return updateOrderErr
		}
		affectedOrderRows, affectedOrderErr := updateOrderResult.RowsAffected()
		if affectedOrderErr != nil {
			return affectedOrderErr
		}
		if affectedOrderRows == 0 {
			return gerror.New("订单取消失败，请重试")
		}

		updateStockResult, updateStockErr := tx.Model(dao.Stock.Table()).
			Ctx(ctx).
			Where(stockColumns.ProductId, orderInfo.ProductId).
			Data(do.Stock{
				AvailableStock: gdb.Raw(fmt.Sprintf("%s + %d", stockColumns.AvailableStock, orderInfo.Quantity)),
				Version:        gdb.Raw(fmt.Sprintf("%s + 1", stockColumns.Version)),
				UpdateTime:     gtime.Now(),
			}).
			Update()
		if updateStockErr != nil {
			return updateStockErr
		}
		affectedStockRows, affectedStockErr := updateStockResult.RowsAffected()
		if affectedStockErr != nil {
			return affectedStockErr
		}
		if affectedStockRows == 0 {
			return gerror.New("库存回补失败")
		}

		remainingValue, valueErr := tx.Model(dao.Stock.Table()).
			Ctx(ctx).
			Where(stockColumns.ProductId, orderInfo.ProductId).
			Value(stockColumns.AvailableStock)
		if valueErr != nil {
			return valueErr
		}

		out = model.CancelOrderOutput{
			OrderId:          int64(orderInfo.Id),
			ProductId:        orderInfo.ProductId,
			ReleasedQuantity: orderInfo.Quantity,
			AvailableStock:   gconv.Int64(remainingValue),
			AlreadyCancelled: false,
		}
		return nil
	})

	return out, err
}
