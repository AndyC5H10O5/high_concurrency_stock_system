package model

type CreateOrderInput struct {
	UserId    int64 `orm:"user_id"`
	ProductId int64 `orm:"product_id"`
	Quantity  int64 `orm:"quantity"`
}

type CreateOrderOutput struct {
	OrderId        int64
	OrderNo        string
	ProductId      int64
	Quantity       int64
	RemainingStock int64
}

type CancelOrderInput struct {
	OrderId int64
}

type CancelOrderOutput struct {
	OrderId          int64
	ProductId        int64
	ReleasedQuantity int64
	AvailableStock   int64
	AlreadyCancelled bool
}
