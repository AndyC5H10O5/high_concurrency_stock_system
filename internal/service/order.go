package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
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

type IOrder interface {
	Create(ctx context.Context, in model.CreateOrderInput) (out model.CreateOrderOutput, err error)
	Cancel(ctx context.Context, in model.CancelOrderInput) (out model.CancelOrderOutput, err error)
}

type sOrder struct{}

// -------------------------
// 	  程序启动时：服务注册
// ------------------------

func init() {
	RegisterOrder(NewOrder()) // 注册
}

func NewOrder() *sOrder {
	return &sOrder{} // 实际服务
}

func RegisterOrder(i IOrder) {
	localOrder = i
}

var localOrder IOrder // 为接口实例赋值: sOrder{}

// ----------------
//     调用阶段
// ----------------

func Order() IOrder {
	if localOrder == nil {
		panic("implement not found for interface IOrder, forgot register?")
	}
	return localOrder // 返回接口实例
}

func generateOrderNo() string {
	// UUID-based order number to avoid collisions under high concurrency.
	return "ORD" + strings.ReplaceAll(uuid.NewString(), "-", "")
}

// ----------------
//    服务逻辑实现
// ----------------

func (s *sOrder) Create(ctx context.Context, in model.CreateOrderInput) (out model.CreateOrderOutput, err error) {
	var (
		stockColumns = dao.Stock.Columns()
		orderNo      = generateOrderNo()
		reserved     bool
	)

	reserved, err = s.reserveStockByLua(ctx, in.ProductId, in.Quantity)
	if err != nil {
		return out, err
	}
	if !reserved {
		return out, gerror.New("库存不足")
	}

	// 事务开启
	err = g.DB().Transaction(ctx, func(ctx context.Context, tx gdb.TX) error {
		// 扣减库存（悲观锁）（QPS锁死300）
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

		// 检查是否扣减成功
		affectedRows, affectedErr := updateResult.RowsAffected()
		if affectedErr != nil {
			return affectedErr
		}
		if affectedRows == 0 {
			return gerror.New("库存不足") // 事务回滚
		}

		// 创建订单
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

		// 获取剩余库存
		remainingValue, valueErr := tx.Model(dao.Stock.Table()).
			Ctx(ctx).
			Where(stockColumns.ProductId, in.ProductId).
			Value(stockColumns.AvailableStock)
		if valueErr != nil {
			return valueErr
		}

		// 返回结果
		out = model.CreateOrderOutput{
			OrderId:        orderID,
			OrderNo:        orderNo,
			ProductId:      in.ProductId,
			Quantity:       in.Quantity,
			RemainingStock: gconv.Int64(remainingValue),
		}
		return nil // 事务提交
	})
	if err != nil {
		releaseErr := s.releaseStockByLua(ctx, in.ProductId, in.Quantity)
		if releaseErr != nil {
			g.Log().Errorf(ctx, "redis compensation failed, productId=%d, quantity=%d, err=%v", in.ProductId, in.Quantity, releaseErr)
		}
	}

	return out, err
}

func (s *sOrder) Cancel(ctx context.Context, in model.CancelOrderInput) (out model.CancelOrderOutput, err error) {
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
