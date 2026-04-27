package consts

import "fmt"

const (
	RedisStockKeyPattern        = "stock:available:%d"
	RedisOrderPendingKeyPattern = "order:pending:%s"
)

func RedisStockKey(productID int64) string {
	return fmt.Sprintf(RedisStockKeyPattern, productID)
}

func RedisOrderPendingKey(orderNo string) string {
	return fmt.Sprintf(RedisOrderPendingKeyPattern, orderNo)
}
