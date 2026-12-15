package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestWorkloadIdentity(t *testing.T) {
	keys := zipfKeys(100000)
	if !slices.Equal(keys, zipfKeys(len(keys))) || slices.Min(keys) < 1 || slices.Max(keys) > 100000 {
		t.Fatal("unstable Zipf sequence")
	}
	if len(payload) != 1024 {
		t.Fatal("payload size")
	}
	for _, n := range []int64{1, 100000} {
		data, err := json.Marshal(order(n))
		if err != nil {
			t.Fatal(err)
		}
		var copy event
		if json.Unmarshal(data, &copy) != nil || copy != order(n) || len(copy.TraceID) != 32 || len(copy.Payload) != 1024 {
			t.Fatal("bad envelope")
		}
	}
}
func TestIncompleteOrCorruptRunFails(t *testing.T) {
	_, err := measure(context.Background(), time.Second, 2, true, func(context.Context, int64) error { return errors.New("corrupt") })
	if err == nil {
		t.Fatal("corruption accepted")
	}
	_, err = measure(context.Background(), time.Nanosecond, 100000, true, func(context.Context, int64) error { return nil })
	if err == nil {
		t.Fatal("incomplete sample accepted")
	}
}
func TestBoundedBatch(t *testing.T) {
	out, err := measure(context.Background(), time.Second, 9, true, func(context.Context, int64) error { return nil })
	if err != nil || out["requestCount"] != 9 {
		t.Fatalf("%v %v", out, err)
	}
}
