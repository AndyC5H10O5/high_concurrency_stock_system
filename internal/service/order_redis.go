package service

import (
	"context"
	"fmt"

	"high_concurrency_stock_system/internal/dao"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/util/gconv"
)

const (
	redisStockKeyPattern = "stock:available:%d"
)

const redisReserveStockLua = `
local current = tonumber(redis.call("GET", KEYS[1]) or "0")
local requestQty = tonumber(ARGV[1])
if requestQty == nil or requestQty <= 0 then
    return -2
end
if current < requestQty then
    return -1
end
return redis.call("DECRBY", KEYS[1], requestQty)
`

const redisReleaseStockLua = `
local releaseQty = tonumber(ARGV[1])
if releaseQty == nil or releaseQty <= 0 then
    return -1
end
return redis.call("INCRBY", KEYS[1], releaseQty)
`

func (s *sOrder) stockCacheKey(productID int64) string {
	return fmt.Sprintf(redisStockKeyPattern, productID)
}

func (s *sOrder) reserveStockByLua(ctx context.Context, productID, quantity int64) (bool, error) {
	if quantity <= 0 {
		return false, gerror.New("下单数量必须大于0")
	}

	if err := s.ensureStockKeyLoaded(ctx, productID); err != nil {
		return false, err
	}

	result, err := g.Redis().Do(ctx, "EVAL", redisReserveStockLua, 1, s.stockCacheKey(productID), quantity)
	if err != nil {
		return false, gerror.Wrap(err, "redis reserve stock failed")
	}

	luaResult := result.Int64()
	switch luaResult {
	case -1:
		return false, nil
	case -2:
		return false, gerror.New("预扣库存参数非法")
	default:
		if luaResult < 0 {
			return false, gerror.Newf("unexpected redis reserve result: %d", luaResult)
		}
		return true, nil
	}
}

func (s *sOrder) releaseStockByLua(ctx context.Context, productID, quantity int64) error {
	if quantity <= 0 {
		return nil
	}

	result, err := g.Redis().Do(ctx, "EVAL", redisReleaseStockLua, 1, s.stockCacheKey(productID), quantity)
	if err != nil {
		return gerror.Wrap(err, "redis release stock failed")
	}

	if result.Int64() < 0 {
		return gerror.Newf("unexpected redis release result: %d", result.Int64())
	}
	return nil
}

func (s *sOrder) ensureStockKeyLoaded(ctx context.Context, productID int64) error {
	key := s.stockCacheKey(productID)
	existsResult, err := g.Redis().Do(ctx, "EXISTS", key)
	if err != nil {
		return gerror.Wrap(err, "redis key exists check failed")
	}
	if existsResult.Int64() > 0 {
		return nil
	}

	stockColumns := dao.Stock.Columns()
	stockValue, err := g.DB().Model(dao.Stock.Table()).
		Ctx(ctx).
		Where(stockColumns.ProductId, productID).
		Value(stockColumns.AvailableStock)
	if err != nil {
		return gerror.Wrap(err, "load stock from db failed")
	}

	availableStock := gconv.Int64(stockValue)
	_, err = g.Redis().Do(ctx, "SETNX", key, availableStock)
	if err != nil {
		return gerror.Wrap(err, "redis setnx stock key failed")
	}
	return nil
}
