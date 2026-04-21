package service

import (
	"context"
	"fmt"

	"high_concurrency_stock_system/internal/dao"
	"high_concurrency_stock_system/internal/model/do"

	"github.com/gogf/gf/v2/database/gdb"
	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gtime"
	"github.com/gogf/gf/v2/util/gconv"
)

type AddStockInput struct {
	ProductId int64
	Quantity  int64
}

type AddStockOutput struct {
	ProductId      int64
	AddedQuantity  int64
	AvailableStock int64
}

type IStock interface {
	Add(ctx context.Context, in AddStockInput) (out AddStockOutput, err error)
}

type sStock struct{}

func NewStock() *sStock {
	return &sStock{}
}

func init() {
	RegisterStock(NewStock())
}

var localStock IStock

func Stock() IStock {
	if localStock == nil {
		panic("implement not found for interface IStock, forgot register?")
	}
	return localStock
}

func RegisterStock(i IStock) {
	localStock = i
}

func (s *sStock) Add(ctx context.Context, in AddStockInput) (out AddStockOutput, err error) {
	stockColumns := dao.Stock.Columns()

	err = g.DB().Transaction(ctx, func(ctx context.Context, tx gdb.TX) error {
		upsertSQL := fmt.Sprintf(
			"INSERT INTO %s (%s, %s, %s, %s) VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE %s = %s + VALUES(%s), %s = %s + 1, %s = VALUES(%s)",
			dao.Stock.Table(),
			stockColumns.ProductId,
			stockColumns.AvailableStock,
			stockColumns.Version,
			stockColumns.UpdateTime,
			stockColumns.AvailableStock,
			stockColumns.AvailableStock,
			stockColumns.AvailableStock,
			stockColumns.Version,
			stockColumns.Version,
			stockColumns.UpdateTime,
			stockColumns.UpdateTime,
		)
		_, execErr := tx.Ctx(ctx).Exec(upsertSQL, in.ProductId, in.Quantity, 0, gtime.Now())
		if execErr != nil {
			return execErr
		}

		remainingValue, valueErr := tx.Model(dao.Stock.Table()).
			Ctx(ctx).
			Where(stockColumns.ProductId, in.ProductId).
			Value(stockColumns.AvailableStock)
		if valueErr != nil {
			return valueErr
		}
		if remainingValue == nil {
			return gerror.New("库存写入失败")
		}

		out = AddStockOutput{
			ProductId:      in.ProductId,
			AddedQuantity:  in.Quantity,
			AvailableStock: gconv.Int64(remainingValue),
		}
		return nil
	})

	return out, err
}

var _ = do.Stock{}
