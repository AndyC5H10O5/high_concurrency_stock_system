package service

import (
	"context"

	"high_concurrency_stock_system/internal/consts"
	"high_concurrency_stock_system/internal/dao"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/util/gconv"
)

const orderPendingTTLSeconds = 60

const redisReserveStockAndStoreOrderLua = `
local current = tonumber(redis.call("GET", KEYS[1]) or "0")
local requestQty = tonumber(ARGV[1])
local pendingTTL = tonumber(ARGV[2])
local orderPayload = ARGV[3]
if requestQty == nil or requestQty <= 0 then
    return -2
end
if pendingTTL == nil or pendingTTL <= 0 then
    return -3
end
if current < requestQty then
    return -1
end
local remaining = redis.call("DECRBY", KEYS[1], requestQty)
redis.call("SET", KEYS[2], orderPayload, "EX", pendingTTL)
return remaining
`

const redisReleaseReservedStockAndOrderLua = `
local releaseQty = tonumber(ARGV[1])
if releaseQty == nil or releaseQty <= 0 then
    return -1
end
redis.call("DEL", KEYS[2])
return redis.call("INCRBY", KEYS[1], releaseQty)
`

func reserveStockAndStorePendingOrderByLua(ctx context.Context, orderNo string, productID, quantity int64, orderJSON string) (bool, error) {
	if orderNo == "" {
		return false, gerror.New("订单号不能为空")
	}
	if quantity <= 0 {
		return false, gerror.New("下单数量必须大于0")
	}
	if orderJSON == "" {
		return false, gerror.New("订单数据不能为空")
	}

	if err := ensureStockKeyLoaded(ctx, productID); err != nil {
		return false, err
	}

	result, err := g.Redis().Do(
		ctx,
		"EVAL",
		redisReserveStockAndStoreOrderLua,
		2,
		consts.RedisStockKey(productID),
		consts.RedisOrderPendingKey(orderNo),
		quantity,
		orderPendingTTLSeconds,
		orderJSON,
	)
	if err != nil {
		return false, gerror.Wrap(err, "redis reserve stock and store pending order failed")
	}

	luaResult := result.Int64()
	switch luaResult {
	case -1:
		return false, nil
	case -2:
		return false, gerror.New("预扣库存参数非法")
	case -3:
		return false, gerror.New("待处理订单过期时间参数非法")
	default:
		if luaResult < 0 {
			return false, gerror.Newf("unexpected redis reserve result: %d", luaResult)
		}
		return true, nil
	}
}

func releaseReservedStockAndPendingOrderByLua(ctx context.Context, orderNo string, productID, quantity int64) error {
	if orderNo == "" {
		return gerror.New("订单号不能为空")
	}
	if quantity <= 0 {
		return nil
	}

	result, err := g.Redis().Do(
		ctx,
		"EVAL",
		redisReleaseReservedStockAndOrderLua,
		2,
		consts.RedisStockKey(productID),
		consts.RedisOrderPendingKey(orderNo),
		quantity,
	)
	if err != nil {
		return gerror.Wrap(err, "redis release reserved stock and pending order failed")
	}

	if result.Int64() < 0 {
		return gerror.Newf("unexpected redis release result: %d", result.Int64())
	}
	return nil
}

func ensureStockKeyLoaded(ctx context.Context, productID int64) error {
	key := consts.RedisStockKey(productID)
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
