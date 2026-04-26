package cmd

import (
	"context"
	"strings"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/net/ghttp"
	"github.com/gogf/gf/v2/os/gcmd"

	"high_concurrency_stock_system/internal/controller/order"
	"high_concurrency_stock_system/internal/controller/stock"
	"high_concurrency_stock_system/internal/service"
)

var (
	Main = gcmd.Command{
		Name:  "main",
		Usage: "main",
		Brief: "start http server",
		Func: func(ctx context.Context, parser *gcmd.Parser) (err error) {
			if err = checkRedisHealth(ctx); err != nil {
				return err
			}
			if err = service.OrderAsyncDispatcher().Start(ctx); err != nil {
				return err
			}
			defer service.OrderAsyncDispatcher().Stop(context.Background())
			s := g.Server()
			s.Group("/", func(group *ghttp.RouterGroup) {
				group.Middleware(ghttp.MiddlewareHandlerResponse)
				group.Bind(
					order.NewV1(),
					stock.NewV1(),
				)
			})
			go func() {
				if consumeErr := service.OrderConsumer().Start(ctx); consumeErr != nil {
					g.Log().Error(ctx, consumeErr)
				}
			}()
			s.Run()
			return nil
		},
	}
)

func checkRedisHealth(ctx context.Context) error {
	pingResult, err := g.Redis().Do(ctx, "PING")
	if err != nil {
		return gerror.Wrap(err, "redis health check failed")
	}
	if !strings.EqualFold(pingResult.String(), "PONG") {
		return gerror.Newf("unexpected redis ping result: %s", pingResult.String())
	}
	g.Log().Info(ctx, "redis health check passed")
	return nil
}
