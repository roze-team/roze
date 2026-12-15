package logic

import (
	"context"
	"google.golang.org/grpc/metadata"
	"net/http"
	"strconv"
	"time"

	"go-zero-rest/internal/svc"
	"go-zero-rest/internal/types"
	"go-zero-rpc/competitiveclient"

	"github.com/zeromicro/go-zero/core/logx"
)

type RpcEchoLogic struct {
	logx.Logger
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func ForwardContext(r *http.Request) (context.Context, context.CancelFunc) {
	ctx := r.Context()
	for _, k := range []string{"x-request-id", "x-trace-id", "idempotency-key", "x-roze-retry-budget-remaining"} {
		if value := r.Header.Get(k); value != "" {
			if k == "x-roze-retry-budget-remaining" {
				budget, _ := strconv.ParseUint(value, 10, 32)
				value = strconv.FormatUint(budget/2, 10)
			}
			ctx = metadata.AppendToOutgoingContext(ctx, k, value)
		}
	}
	if ms, err := strconv.ParseUint(r.Header.Get("x-roze-timeout-ms"), 10, 32); err == nil {
		return context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
	}
	return ctx, func() {}
}

func NewRpcEchoLogic(ctx context.Context, svcCtx *svc.ServiceContext) *RpcEchoLogic {
	return &RpcEchoLogic{
		Logger: logx.WithContext(ctx),
		ctx:    ctx,
		svcCtx: svcCtx,
	}
}

func (l *RpcEchoLogic) RpcEcho(req *types.EchoRequest) (*types.EchoResponse, error) {
	response, err := l.svcCtx.Competitive.Echo(
		l.ctx,
		&competitiveclient.EchoRequest{Payload: []byte(req.Payload)},
	)
	if err != nil {
		return nil, err
	}
	return &types.EchoResponse{Payload: string(response.Payload)}, nil
}
