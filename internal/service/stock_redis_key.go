package service

import "fmt"

const redisStockKeyPattern = "stock:available:%d"

func stockCacheKey(productID int64) string {
	return fmt.Sprintf(redisStockKeyPattern, productID)
}
