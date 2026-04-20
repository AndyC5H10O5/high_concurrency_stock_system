package order

import "high_concurrency_stock_system/api/order"

type ControllerV1 struct{}

func NewV1() order.IOrderV1 {
	return &ControllerV1{}
}
