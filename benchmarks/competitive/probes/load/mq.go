package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	_ "github.com/lib/pq"
	"github.com/nats-io/nats.go"
	"github.com/segmentio/kafka-go"
)

const subject = "competitive.orders.v1"
const topic = "competitive.confirmed.v1"

type event struct {
	SchemaVersion  int    `json:"schemaVersion"`
	EventID        string `json:"eventId"`
	RequestID      string `json:"requestId"`
	TraceID        string `json:"traceId"`
	IdempotencyKey string `json:"idempotencyKey"`
	Sequence       int64  `json:"sequence"`
	Payload        string `json:"payload"`
}

func order(n int64) event {
	return event{1, fmt.Sprintf("evt-%012d", n), fmt.Sprintf("req-%012d", n), fmt.Sprintf("%032x", n), fmt.Sprintf("idem-%012d", n), n, payload}
}

// Both services own their inbox/effect/outbox transaction. Only dispatch and
// observation are shared. Never publish the ingress body in place of the stored row.
func dispatch(ctx context.Context, db *sql.DB, w *kafka.Writer, data []byte) error {
	var e event
	if err := json.Unmarshal(data, &e); err != nil {
		return err
	}
	if e != order(e.Sequence) {
		return fmt.Errorf("event mismatch %d", e.Sequence)
	}
	var ack struct{ Accepted bool }
	if err := request(ctx, "POST", rest+"events", map[string]string{"event": string(data)}, &ack); err != nil {
		return err
	}
	var value, state, destination string
	err := db.QueryRowContext(ctx, "SELECT payload,state,topic FROM competitive_outbox WHERE event_id=$1", e.EventID).Scan(&value, &state, &destination)
	if err != nil {
		return err
	}
	if value != e.Payload || destination != topic {
		return fmt.Errorf("outbox mismatch %s", e.EventID)
	}
	if state == "published" && !ack.Accepted {
		return nil
	}
	if !ack.Accepted || state != "pending" {
		return fmt.Errorf("unexpected state %s for %s", state, e.EventID)
	}
	if err = w.WriteMessages(ctx, kafka.Message{Key: []byte(e.EventID), Value: []byte(value)}); err != nil {
		return err
	}
	result, err := db.ExecContext(ctx, "UPDATE competitive_outbox SET state='published',published_at=now() WHERE event_id=$1 AND state='pending'", e.EventID)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return fmt.Errorf("publish transition failed %s", e.EventID)
	}
	return nil
}
func messages(ctx context.Context, d time.Duration, smoke bool) (summary, error) {
	count := int64(100000)
	if os.Args[3] == "warmup" {
		count = 50000
	}
	if smoke {
		count = 12
	}
	db, err := sql.Open("postgres", os.Getenv("BENCH_POSTGRES"))
	if err != nil {
		return nil, err
	}
	defer db.Close()
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(32)
	nc, err := nats.Connect(os.Getenv("BENCH_NATS"), nats.NoReconnect(), nats.Timeout(time.Second))
	if err != nil {
		return nil, err
	}
	defer nc.Close()
	broker := os.Getenv("BENCH_KAFKA")
	// Group offsets alone would miss an extra record appended after the last
	// expected confirmation. Compare the single partition's high water marks.
	leader, err := kafka.DialLeader(ctx, "tcp", broker, topic, 0)
	if err != nil {
		return nil, err
	}
	defer leader.Close()
	if deadline, ok := ctx.Deadline(); ok {
		leader.SetDeadline(deadline)
	}
	before, err := leader.ReadLastOffset()
	if err != nil {
		return nil, err
	}
	writer := &kafka.Writer{Addr: kafka.TCP(broker), Topic: topic, RequiredAcks: kafka.RequireAll, MaxAttempts: 1, BatchTimeout: time.Millisecond, Balancer: &kafka.Hash{}}
	defer writer.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{broker}, Topic: topic, GroupID: "competitive-confirmation-v1", MaxWait: 100 * time.Millisecond, StartOffset: kafka.FirstOffset})
	defer reader.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	confirmations := make(chan error, 1)
	go func() {
		seen := make(map[string]bool)
		var last kafka.Message
		for int64(len(seen)) < count {
			m, err := reader.FetchMessage(ctx)
			if err != nil {
				confirmations <- err
				return
			}
			id := string(m.Key)
			var seq int64
			if _, err = fmt.Sscanf(id, "evt-%d", &seq); err != nil || seq < 1 || seq > count || order(seq).EventID != id || seen[id] || string(m.Value) != payload {
				confirmations <- fmt.Errorf("duplicate or corrupt Kafka confirmation %s", id)
				return
			}
			seen[id] = true
			last = m
		}
		// The isolated topic has one partition.
		if last.Partition != 0 {
			confirmations <- fmt.Errorf("expected single partition")
			return
		}
		confirmations <- reader.CommitMessages(ctx, last)
	}()
	var workers sync.WaitGroup
	slots := make(chan struct{}, 128)
	sub, err := nc.Subscribe(subject, func(m *nats.Msg) {
		slots <- struct{}{}
		workers.Go(func() {
			defer func() { <-slots }()
			err := dispatch(ctx, db, writer, m.Data)
			if err != nil {
				_ = m.Respond([]byte(err.Error()))
				return
			}
			_ = m.Respond([]byte("ok"))
		})
	})
	if err != nil {
		return nil, err
	}
	defer func() { sub.Unsubscribe(); workers.Wait() }()
	if err = nc.FlushTimeout(time.Second); err != nil {
		return nil, err
	}
	send := func(ctx context.Context, n int64) error {
		data, _ := json.Marshal(order(n))
		timeout, done := context.WithTimeout(ctx, 2*time.Second)
		defer done()
		reply, err := nc.RequestWithContext(timeout, subject, data)
		if err != nil {
			return err
		}
		if string(reply.Data) != "ok" {
			return fmt.Errorf("event %d: %s", n, reply.Data)
		}
		return nil
	}
	out, err := measure(ctx, d, count, smoke, send)
	if err != nil {
		return nil, err
	}
	if err = send(ctx, 1); err != nil {
		return nil, fmt.Errorf("duplicate delivery: %w", err)
	}
	if err = <-confirmations; err != nil {
		return nil, err
	}
	after, err := leader.ReadLastOffset()
	if err != nil {
		return nil, err
	}
	if after-before != count {
		return nil, fmt.Errorf("Kafka appended %d messages for %d unique events", after-before, count)
	}
	out["kafkaAppended"] = after - before
	var inbox, outbox, effects, verified int64
	err = db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM competitive_inbox),
 (SELECT count(*) FROM competitive_outbox),(SELECT count(*) FROM competitive_effects),count(*)
 FROM competitive_inbox i JOIN competitive_effects e USING(event_id,sequence)
 JOIN competitive_outbox o USING(event_id) WHERE o.state='published' AND o.payload=i.payload
 AND i.request_id='req-'||lpad(i.sequence::text,12,'0') AND i.trace_id=lpad(to_hex(i.sequence),32,'0')
 AND i.idempotency_key='idem-'||lpad(i.sequence::text,12,'0')`).Scan(&inbox, &outbox, &effects, &verified)
	if err != nil {
		return nil, err
	}
	if inbox != count || outbox != count || effects != count || verified != count {
		return nil, fmt.Errorf("persistence mismatch: %d/%d/%d/%d", inbox, outbox, effects, verified)
	}
	out["confirmedCount"] = verified
	out["duplicateEffects"] = effects - count
	return out, nil
}
