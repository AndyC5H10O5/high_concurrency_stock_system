package service

import "fmt"

const redisOrderPendingKeyPattern = "order:pending:%s"

func orderPendingCacheKey(orderNo string) string {
	return fmt.Sprintf(redisOrderPendingKeyPattern, orderNo)
}
