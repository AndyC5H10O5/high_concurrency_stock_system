// =================================================================================
// Code generated and maintained by GoFrame CLI tool. DO NOT EDIT.
// =================================================================================

package entity

import (
	"github.com/gogf/gf/v2/os/gtime"
)

// Orders is the golang structure for table orders.
type Orders struct {
	Id         uint64      `json:"id"         orm:"id"          description:""`          //
	OrderNo    string      `json:"orderNo"    orm:"order_no"    description:""`          //
	UserId     int64       `json:"userId"     orm:"user_id"     description:""`          //
	ProductId  int64       `json:"productId"  orm:"product_id"  description:""`          //
	Quantity   int64       `json:"quantity"   orm:"quantity"    description:""`          //
	Status     int         `json:"status"     orm:"status"      description:"1-created"` // 1-created
	CreateTime *gtime.Time `json:"createTime" orm:"create_time" description:""`          //
	UpdateTime *gtime.Time `json:"updateTime" orm:"update_time" description:""`          //
}
