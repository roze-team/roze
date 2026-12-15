package logic

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"go-zero-rest/internal/svc"
	"go-zero-rest/internal/types"
	"os"
	"sync"
	"time"
)

var database = sync.OnceValues(func() (*sql.DB, error) {
	db, err := sql.Open("postgres", os.Getenv("BENCH_POSTGRES"))
	if err == nil {
		db.SetMaxOpenConns(32)
		db.SetMaxIdleConns(32)
	}
	return db, err
})
var cache = sync.OnceValues(func() (*redis.Client, error) {
	opts, err := redis.ParseURL(os.Getenv("BENCH_REDIS"))
	if err != nil {
		return nil, err
	}
	opts.PoolSize = 32
	opts.MaxActiveConns = 32
	opts.DialTimeout = time.Second
	opts.MaxRetries = -1
	return redis.NewClient(opts), nil
})

type GetItemLogic struct{ ctx context.Context }

func NewGetItemLogic(ctx context.Context, _ *svc.ServiceContext) *GetItemLogic {
	return &GetItemLogic{ctx}
}
func (l *GetItemLogic) GetItem(req *types.ItemRequest) (*types.ItemResponse, error) {
	c, err := cache()
	if err != nil {
		return nil, err
	}
	key := fmt.Sprintf("competitive:item:%d:v1", req.Id)
	row := &types.ItemResponse{Id: req.Id}
	raw, err := c.Get(l.ctx, key).Bytes()
	if err == nil {
		fields := []any{&row.Version, &row.Name, &row.Payload}
		if err = json.Unmarshal(raw, &fields); err != nil {
			return nil, err
		}
		return row, nil
	}
	if err != redis.Nil {
		return nil, err
	}
	db, err := database()
	if err != nil {
		return nil, err
	}
	err = db.QueryRowContext(l.ctx, "SELECT version,name,payload FROM items WHERE id=$1", req.Id).Scan(&row.Version, &row.Name, &row.Payload)
	if err != nil {
		return nil, err
	}
	raw, err = json.Marshal([]any{row.Version, row.Name, row.Payload})
	if err != nil {
		return nil, err
	}
	return row, c.Set(l.ctx, key, raw, 300*time.Second).Err()
}
