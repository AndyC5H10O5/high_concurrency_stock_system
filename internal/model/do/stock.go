// =================================================================================
// Code generated and maintained by GoFrame CLI tool. DO NOT EDIT.
// =================================================================================

package do

import (
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gtime"
)

// Stock is the golang structure of table stock for DAO operations like Where/Data.
type Stock struct {
	g.Meta         `orm:"table:stock, do:true"`
	Id             any         //
	ProductId      any         //
	AvailableStock any         //
	Version        any         //
	UpdateTime     *gtime.Time //
	CreateTime     *gtime.Time //
}
