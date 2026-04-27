package model

type CreateOrderInput struct {
	UserId    int64 `orm:"user_id"`
	ProductId int64 `orm:"product_id"`
	Quantity  int64 `orm:"quantity"`
}

type CreateOrderAcceptedOutput struct {
	Accepted bool
	OrderNo  string
	Message  string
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
