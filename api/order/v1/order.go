package v1

import "github.com/gogf/gf/v2/frame/g"

// 入参出参定义，实际 Post /order/create 命中的是Controller的Create方法

type CreateReq struct {
	g.Meta    `path:"/order/create" method:"post" tags:"Order" summary:"Create order and deduct stock"`
	UserId    int64 `json:"userId" v:"required|min:1#userId不能为空|userId必须大于0" dc:"用户ID"`
	ProductId int64 `json:"productId" v:"required|min:1#productId不能为空|productId必须大于0" dc:"商品ID"`
	Quantity  int64 `json:"quantity" v:"required|min:1#quantity不能为空|quantity必须大于0" dc:"下单数量"`
}

type CreateRes struct {
	OrderId        int64  `json:"orderId" dc:"订单ID"`
	OrderNo        string `json:"orderNo" dc:"订单号"`
	ProductId      int64  `json:"productId" dc:"商品ID"`
	Quantity       int64  `json:"quantity" dc:"下单数量"`
	RemainingStock int64  `json:"remainingStock" dc:"剩余库存"`
}

type CancelReq struct {
	g.Meta  `path:"/order/cancel" method:"delete" tags:"Order" summary:"Cancel order and release stock"`
	OrderId int64 `json:"orderId" v:"required|min:1#orderId不能为空|orderId必须大于0" dc:"订单ID"`
}

type CancelRes struct {
	OrderId          int64 `json:"orderId" dc:"订单ID"`
	ProductId        int64 `json:"productId" dc:"商品ID"`
	ReleasedQuantity int64 `json:"releasedQuantity" dc:"释放库存数量"`
	AvailableStock   int64 `json:"availableStock" dc:"释放后可用库存"`
	AlreadyCancelled bool  `json:"alreadyCancelled" dc:"是否已是取消状态"`
}
