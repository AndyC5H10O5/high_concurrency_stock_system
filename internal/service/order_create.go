package service

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"high_concurrency_stock_system/internal/dao"
	"high_concurrency_stock_system/internal/model"
	"high_concurrency_stock_system/internal/model/do"

	"github.com/gogf/gf/v2/database/gdb"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gtime"
	"github.com/gogf/gf/v2/util/gconv"
)

type IOrderCreate interface {
	Create(ctx context.Context, in model.CreateOrderInput) (out model.CreateOrderOutput, err error)
}

type sOrderCreate struct{}

func init() {
	RegisterOrderCreate(NewOrderCreate())
}

func NewOrderCreate() *sOrderCreate {
	return &sOrderCreate{}
}

func RegisterOrderCreate(i IOrderCreate) {
	localOrderCreate = i
}

var localOrderCreate IOrderCreate

func OrderCreate() IOrderCreate {
	if localOrderCreate == nil {
		panic("implement not found for interface IOrderCreate, forgot register?")
	}
	return localOrderCreate
}

func generateOrderNo() string {
	return "ORD" + strings.ReplaceAll(uuid.NewString(), "-", "")
}

func (s *sOrderCreate) Create(ctx context.Context, in model.CreateOrderInput) (out model.CreateOrderOutput, err error) {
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
	if err != nil {
		releaseErr := s.releaseStockByLua(ctx, in.ProductId, in.Quantity)
		if releaseErr != nil {
			g.Log().Errorf(ctx, "redis compensation failed, productId=%d, quantity=%d, err=%v", in.ProductId, in.Quantity, releaseErr)
		}
	}

	return out, err
}
