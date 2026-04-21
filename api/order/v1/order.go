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
