package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"time"

	"google.golang.org/grpc"
)

// Use an isolated registry and service for each run. Only dial the three
// loopback endpoints just registered, even if a registry is misconfigured.
func register(ctx context.Context, backend string, remove bool) error {
	for i := 0; i < 3; i++ {
		port := 19090 + i
		name := "competitive-" + strconv.Itoa(i)
		var err error
		if backend == "etcd" {
			key := base64.StdEncoding.EncodeToString([]byte("/competitive/" + name))
			data := map[string]string{"key": key}
			op := "deleterange"
			if !remove {
				op = "put"
				data["value"] = base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("127.0.0.1:%d", port)))
			}
			err = request(ctx, "POST", os.Getenv("BENCH_ETCD")+"/v3/kv/"+op, data, nil)
		} else {
			url := os.Getenv("BENCH_CONSUL") + "/v1/agent/service/"
			if remove {
				err = request(ctx, "PUT", url+"deregister/"+name, nil, nil)
			} else {
				err = request(ctx, "PUT", url+"register", map[string]any{"ID": name, "Name": "competitive", "Address": "127.0.0.1", "Port": port}, nil)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func discover(ctx context.Context, backend string) ([]string, error) {
	var addrs []string
	if backend == "etcd" {
		encode := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
		var result struct{ Kvs []struct{ Value []byte } }
		err := request(ctx, "POST", os.Getenv("BENCH_ETCD")+"/v3/kv/range", map[string]string{"key": encode("/competitive/"), "range_end": encode("/competitive0")}, &result)
		if err != nil {
			return nil, err
		}
		for _, kv := range result.Kvs {
			addrs = append(addrs, string(kv.Value))
		}
	} else {
		var result []struct {
			ServiceAddress string
			ServicePort    int
		}
		if err := request(ctx, "GET", os.Getenv("BENCH_CONSUL")+"/v1/catalog/service/competitive", nil, &result); err != nil {
			return nil, err
		}
		for _, s := range result {
			addrs = append(addrs, net.JoinHostPort(s.ServiceAddress, strconv.Itoa(s.ServicePort)))
		}
	}
	slices.Sort(addrs)
	if !slices.Equal(addrs, []string{"127.0.0.1:19090", "127.0.0.1:19091", "127.0.0.1:19092"}) {
		return nil, fmt.Errorf("registry returned %v", addrs)
	}
	return addrs, nil
}

func exercise(ctx context.Context, backend string, d time.Duration, smoke bool) (summary, error) {
	defer register(context.Background(), backend, true)
	if err := register(ctx, backend, false); err != nil {
		return nil, err
	}
	var addrs []string
	var err error
	for range 50 {
		addrs, err = discover(ctx, backend)
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		return nil, err
	}
	conns := make([]*grpc.ClientConn, 3)
	for i, addr := range addrs {
		c, err := dial(addr)
		if err != nil {
			return nil, err
		}
		defer c.Close()
		conns[i] = c
		if err = echo(ctx, c); err != nil {
			return nil, err
		}
	}
	marker := os.Getenv("COMPETITIVE_SLOW_MARKER")
	after, span := 30*time.Second, 15*time.Second
	if smoke {
		after, span, d = 300*time.Millisecond, 1200*time.Millisecond, 3*time.Second
	}
	if d <= after+span {
		after, span = d/2, d/4
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		return nil, errors.New("fault marker already present")
	}
	var slow, recovered bool
	var recovery float64
	var injected, cleared time.Time
	start := time.Now()
	defer os.Remove(marker)
	// One outstanding call per observation; do not let faster nodes mask
	// failure of the affected endpoint. Re-read the registry at recovery.
	var costs []float64
	for time.Since(start) < d {
		if injected.IsZero() && time.Since(start) >= after {
			if err = os.WriteFile(marker, []byte(backend), 0600); err != nil {
				return nil, err
			}
			injected = time.Now()
			timer := time.AfterFunc(span, func() { os.Remove(marker) })
			defer timer.Stop()
		}
		if !injected.IsZero() && cleared.IsZero() && time.Since(injected) >= span {
			cleared = injected.Add(span)
			if _, err = discover(ctx, backend); err != nil {
				return nil, err
			}
		}
		idx := len(costs) % 3
		t := time.Now()
		if err = echo(ctx, conns[idx]); err != nil {
			return nil, err
		}
		elapsed := time.Since(t)
		costs = append(costs, float64(elapsed)/1e6)
		if idx == 2 && !injected.IsZero() {
			if cleared.IsZero() && elapsed >= 450*time.Millisecond {
				slow = true
			}
			if !cleared.IsZero() && !recovered && elapsed < 250*time.Millisecond {
				recovery = float64(time.Since(cleared)) / 1e6
				recovered = true
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !slow || !recovered {
		return nil, fmt.Errorf("%s missing slow observation or recovery", backend)
	}
	slices.Sort(costs)
	out := summary{"requestCount": len(costs), "errorCount": 0, "recoveryTimeMs": recovery}
	for _, p := range []int{50, 95, 99} {
		out[fmt.Sprintf("p%dLatencyMs", p)] = costs[(len(costs)*p-1)/100]
	}
	return out, nil
}
func fault(ctx context.Context, d time.Duration, smoke bool) (summary, error) {
	a, err := exercise(ctx, "etcd", d, smoke)
	if err != nil {
		return nil, err
	}
	b, err := exercise(ctx, "consul", d, smoke)
	if err != nil {
		return nil, err
	}
	out := summary{"backends": map[string]summary{"etcd": a, "consul": b}, "errorCount": 0, "requestCount": a["requestCount"].(int) + b["requestCount"].(int)}
	for _, field := range []string{"recoveryTimeMs", "p50LatencyMs", "p95LatencyMs", "p99LatencyMs"} {
		out[field] = max(a[field].(float64), b[field].(float64))
	}
	return out, nil
}
