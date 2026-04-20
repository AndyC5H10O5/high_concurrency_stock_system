package main

import (
	_ "high_concurrency_stock_system/internal/packed"

	"github.com/gogf/gf/v2/os/gctx"

	"high_concurrency_stock_system/internal/cmd"
)

func main() {
	cmd.Main.Run(gctx.GetInitCtx())
}
