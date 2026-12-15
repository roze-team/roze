package logic

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"go-zero-rest/internal/svc"
	"go-zero-rest/internal/types"
)

//go:embed persist.sql
var persistSQL string

type PersistLogic struct{ ctx context.Context }

func NewPersistLogic(ctx context.Context, _ *svc.ServiceContext) *PersistLogic {
	return &PersistLogic{ctx}
}
func (l *PersistLogic) Persist(req *types.EventRequest) (*types.EventResponse, error) {
	var e struct {
		SchemaVersion                                        int
		EventID, RequestID, TraceID, IdempotencyKey, Payload string
		Sequence                                             int64
	}
	if err := json.Unmarshal([]byte(req.Event), &e); err != nil {
		return nil, err
	}
	if e.SchemaVersion != 1 {
		return nil, fmt.Errorf("unknown event schema")
	}
	db, err := database()
	if err != nil {
		return nil, err
	}
	result, err := db.ExecContext(l.ctx, persistSQL, e.EventID, e.RequestID, e.TraceID, e.IdempotencyKey, e.Sequence, e.Payload)
	if err != nil {
		return nil, err
	}
	n, err := result.RowsAffected()
	return &types.EventResponse{Accepted: n == 1}, err
}
