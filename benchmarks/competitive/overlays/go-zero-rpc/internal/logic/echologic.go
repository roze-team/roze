package logic

import (
	"bytes"
	"context"
	"errors"
	"google.golang.org/grpc/metadata"
	"os"
	"time"

	"go-zero-rpc/competitive/competitive"
	"go-zero-rpc/internal/svc"

	"github.com/zeromicro/go-zero/core/logx"
)

type EchoLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	logx.Logger
}

func NewEchoLogic(ctx context.Context, svcCtx *svc.ServiceContext) *EchoLogic {
	return &EchoLogic{
		ctx:    ctx,
		svcCtx: svcCtx,
		Logger: logx.WithContext(ctx),
	}
}

func (l *EchoLogic) Echo(in *competitive.EchoRequest) (*competitive.EchoResponse, error) {
	if bytes.HasPrefix(in.Payload, []byte("ctx:")) {
		if len(in.Payload) < 36 {
			return nil, errors.New("short context probe")
		}
		token := string(in.Payload[4:36])
		headers, _ := metadata.FromIncomingContext(l.ctx)
		for key, value := range map[string]string{"x-request-id": "req-" + token, "x-trace-id": token, "idempotency-key": "idem-" + token, "x-roze-retry-budget-remaining": "1"} {
			if v := headers.Get(key); len(v) != 1 || v[0] != value {
				return nil, errors.New("context mismatch: " + key)
			}
		}
		deadline, ok := l.ctx.Deadline()
		if !ok || time.Until(deadline) <= 0 || time.Until(deadline) > 1710*time.Millisecond {
			return nil, errors.New("deadline mismatch")
		}
	}
	if marker := os.Getenv("COMPETITIVE_SLOW_MARKER"); marker != "" {
		if _, err := os.Stat(marker); err == nil {
			select {
			case <-time.After(500 * time.Millisecond):
			case <-l.ctx.Done():
				return nil, l.ctx.Err()
			}
		}
	}
	return &competitive.EchoResponse{Payload: in.Payload}, nil
}
