// =================================================================================
// Code generated and maintained by GoFrame CLI tool. DO NOT EDIT.
// =================================================================================

package entity

import (
	"github.com/gogf/gf/v2/os/gtime"
)

// Stock is the golang structure for table stock.
type Stock struct {
	Id             uint64      `json:"id"             orm:"id"              description:""` //
	ProductId      int64       `json:"productId"      orm:"product_id"      description:""` //
	AvailableStock int64       `json:"availableStock" orm:"available_stock" description:""` //
	Version        int64       `json:"version"        orm:"version"         description:""` //
	UpdateTime     *gtime.Time `json:"updateTime"     orm:"update_time"     description:""` //
	CreateTime     *gtime.Time `json:"createTime"     orm:"create_time"     description:""` //
}
