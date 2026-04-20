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
