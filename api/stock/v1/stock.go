package v1

import "github.com/gogf/gf/v2/frame/g"

type AddReq struct {
	g.Meta    `path:"/stock/add" method:"post" tags:"Stock" summary:"Add stock by product"`
	ProductId int64 `json:"productId" v:"required|min:1#productId不能为空|productId必须大于0" dc:"商品ID"`
	Quantity  int64 `json:"quantity" v:"required|min:1#quantity不能为空|quantity必须大于0" dc:"增加库存数量"`
}

type AddRes struct {
	ProductId      int64 `json:"productId" dc:"商品ID"`
	AddedQuantity  int64 `json:"addedQuantity" dc:"本次增加数量"`
	AvailableStock int64 `json:"availableStock" dc:"增加后的可用库存"`
}

type SetReq struct {
	g.Meta    `path:"/stock/set" method:"post" tags:"Stock" summary:"Set stock to exact quantity"`
	ProductId int64 `json:"productId" v:"required|min:1#productId不能为空|productId必须大于0" dc:"商品ID"`
	Quantity  int64 `json:"quantity" v:"required|min:0#quantity不能为空|quantity不能小于0" dc:"设置后的可用库存"`
}

type SetRes struct {
	ProductId      int64 `json:"productId" dc:"商品ID"`
	AvailableStock int64 `json:"availableStock" dc:"设置后的可用库存"`
}
