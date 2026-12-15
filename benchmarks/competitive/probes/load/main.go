// Linux load generator. The service process counters are sampled by the parent,
// so load generation and the shared correctness probes are outside the CPU total.
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var client = &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 512, DialContext: (&net.Dialer{Timeout: time.Second}).DialContext}}
var payload = strings.Repeat("r", 1024)

const rest = "http://127.0.0.1:18080/v1/"

func request(ctx context.Context, method, url string, input, output any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("%s returned %s", url, res.Status)
	}
	if output == nil {
		_, err = io.Copy(io.Discard, res.Body)
		return err
	}
	return json.NewDecoder(res.Body).Decode(output)
}

func dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
}
func echo(ctx context.Context, c *grpc.ClientConn) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	// EchoRequest and EchoResponse each contain one bytes field at tag 1.
	var reply wrapperspb.BytesValue
	if err := c.Invoke(ctx, "/competitive.v1.Competitive/Echo", wrapperspb.Bytes([]byte(payload)), &reply); err != nil {
		return err
	}
	if string(reply.Value) != payload {
		return errors.New("gRPC payload mismatch")
	}
	return nil
}

type summary map[string]any
type action func(context.Context, int64) error

func measure(ctx context.Context, duration time.Duration, limit int64, smoke bool, run action) (summary, error) {
	var index atomic.Int64
	var wg sync.WaitGroup
	var mu sync.Mutex
	var calls, failures int
	// Bounded, 10 microsecond buckets up to the request deadline plus drain.
	hist := make([]int, 300001)
	var first error
	start := time.Now()
	steps := []int{1, 8, 32, 128, 512}
	if limit > 0 {
		steps = []int{96}
	}
	if smoke {
		steps = []int{2}
	}
	for step, n := range steps {
		until := start.Add(duration * time.Duration(step+1) / time.Duration(len(steps)))
		for range n {
			wg.Go(func() {
				for time.Now().Before(until) && ctx.Err() == nil {
					seq := index.Add(1)
					if limit > 0 && seq > limit {
						return
					}
					if limit > 0 && !smoke {
						time.Sleep(time.Until(start.Add(duration * time.Duration(seq-1) / time.Duration(limit))))
					}
					before := time.Now()
					err := run(ctx, seq)
					bucket := min(len(hist)-1, int(time.Since(before).Microseconds()/10))
					mu.Lock()
					calls++
					hist[bucket]++
					if err != nil {
						failures++
						if first == nil {
							first = err
						}
					}
					mu.Unlock()
					if err != nil {
						return
					}
					if smoke {
						time.Sleep(15 * time.Millisecond)
					}
				}
			})
		}
		wg.Wait()
		if first != nil {
			return nil, fmt.Errorf("%d failures in %d calls: %w", failures, calls, first)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if int64(calls) == limit && limit > 0 {
			break
		}
	}
	if calls == 0 || (limit > 0 && int64(calls) != limit) {
		return nil, fmt.Errorf("incomplete sample: %d calls, target %d", calls, limit)
	}
	out := summary{"requestCount": calls, "errorCount": failures}
	for _, p := range []int{50, 95, 99} {
		total := 0
		for i, v := range hist {
			total += v
			if total*100 >= calls*p {
				out[fmt.Sprintf("p%dLatencyMs", p)] = float64(i+1) / 100
				break
			}
		}
	}
	return out, nil
}

func httpEcho(path string) action {
	return func(ctx context.Context, _ int64) error {
		var res struct{ Payload string }
		if err := request(ctx, "POST", rest+path, map[string]string{"payload": payload}, &res); err != nil {
			return err
		}
		if res.Payload != payload {
			return errors.New("HTTP payload mismatch")
		}
		return nil
	}
}

func zipfKeys(count int) []int {
	cdf := make([]float64, 100000)
	var sum float64
	for i := range cdf {
		sum += math.Pow(float64(i+1), -0.99)
		cdf[i] = sum
	}
	rng := rand.New(rand.NewSource(20260718))
	ids := make([]int, count)
	for i := range ids {
		j, _ := slices.BinarySearch(cdf, rng.Float64()*sum)
		ids[i] = j + 1
	}
	return ids
}
func item(ctx context.Context, id int) error {
	var v struct {
		ID, Version   int
		Name, Payload string
	}
	if err := request(ctx, "GET", rest+"items/"+strconv.Itoa(id), nil, &v); err != nil {
		return err
	}
	if v.ID != id || v.Version != 1 || v.Name != "item-"+strconv.Itoa(id) || v.Payload != strings.Repeat(string(rune('a'+id%26)), 1024) {
		return fmt.Errorf("incorrect seed row %d: got id %d", id, v.ID)
	}
	return nil
}

func database(ctx context.Context, d time.Duration, smoke bool) (summary, error) {
	opts, err := redis.ParseURL(os.Getenv("BENCH_REDIS"))
	if err != nil {
		return nil, err
	}
	r := redis.NewClient(opts)
	defer r.Close()
	// Use a separate Redis DB per sample. Verify a real miss, its fill and a hit.
	const key = "competitive:item:100000:v1"
	if err = r.Del(ctx, key).Err(); err != nil {
		return nil, err
	}
	if err = item(ctx, 100000); err != nil {
		return nil, err
	}
	ttl, err := r.TTL(ctx, key).Result()
	if err != nil || ttl <= 0 || ttl > 300*time.Second {
		return nil, fmt.Errorf("unexpected fill TTL %s: %v", ttl, err)
	}
	if err = item(ctx, 100000); err != nil {
		return nil, err
	}
	stats := func() (int64, int64, error) {
		info, e := r.Info(ctx, "stats").Result()
		if e != nil {
			return 0, 0, e
		}
		var hits, misses int64
		for _, line := range strings.Split(info, "\n") {
			fmt.Sscanf(line, "keyspace_hits:%d", &hits)
			fmt.Sscanf(line, "keyspace_misses:%d", &misses)
		}
		return hits, misses, nil
	}
	ids := zipfKeys(100000)
	// Prime the actual working set before forcing one cold lookup per ten requests.
	db, err := sql.Open("postgres", os.Getenv("BENCH_POSTGRES"))
	if err != nil {
		return nil, err
	}
	defer db.Close()
	keys := slices.Clone(ids)
	slices.Sort(keys)
	keys = slices.Compact(keys)
	rows, err := db.QueryContext(ctx, "SELECT id,version,name,payload FROM items WHERE id=ANY($1)", pq.Array(keys))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pipe := r.Pipeline()
	loaded := 0
	for rows.Next() {
		var id, version int
		var name, value string
		if err := rows.Scan(&id, &version, &name, &value); err != nil {
			return nil, err
		}
		v, _ := json.Marshal([]any{version, name, value})
		pipe.Set(ctx, fmt.Sprintf("competitive:item:%d:v1", id), v, 300*time.Second)
		loaded++
		if pipe.Len() == 500 {
			if _, err = pipe.Exec(ctx); err != nil {
				return nil, err
			}
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if loaded != len(keys) {
		return nil, fmt.Errorf("missing seed rows: %d/%d", loaded, len(keys))
	}
	if _, err = pipe.Exec(ctx); err != nil {
		return nil, err
	}
	h, m, err := stats()
	if err != nil {
		return nil, err
	}
	out, err := measure(ctx, d, 0, smoke, func(ctx context.Context, n int64) error {
		id := ids[(n-1)%int64(len(ids))]
		if n%10 == 0 {
			if e := r.Del(ctx, fmt.Sprintf("competitive:item:%d:v1", id)).Err(); e != nil {
				return e
			}
		}
		return item(ctx, id)
	})
	if err != nil {
		return nil, err
	}
	h2, m2, err := stats()
	if err != nil {
		return nil, err
	}
	hits, misses := h2-h, m2-m
	if hits == 0 || misses == 0 {
		return nil, fmt.Errorf("missing cache hits or misses: %d/%d", hits, misses)
	}
	ratio := float64(hits) / float64(hits+misses)
	if math.Abs(ratio-0.9) > 0.03 {
		return nil, fmt.Errorf("cache hit ratio %.4f outside target tolerance", ratio)
	}
	out["cacheHitRatio"] = ratio
	return out, nil
}

func run(ctx context.Context, scenario string, d time.Duration, smoke bool) (summary, error) {
	switch scenario {
	case "rest-json":
		return measure(ctx, d, 0, smoke, httpEcho("echo"))
	case "rest-rpc":
		return measure(ctx, d, 0, smoke, httpEcho("rpc-echo"))
	case "unary-rpc":
		c, err := dial("127.0.0.1:19090")
		if err != nil {
			return nil, err
		}
		defer c.Close()
		return measure(ctx, d, 0, smoke, func(ctx context.Context, _ int64) error { return echo(ctx, c) })
	case "db-cache-aside":
		return database(ctx, d, smoke)
	case "mq-outbox-inbox":
		return messages(ctx, d, smoke)
	case "registry-slow-node-fault":
		return fault(ctx, d, smoke)
	}
	return nil, errors.New("invalid scenario")
}

func main() {
	if len(os.Args) != 4 {
		panic("scenario duration mode required")
	}
	d, err := time.ParseDuration(os.Args[2])
	if err != nil || d <= 0 {
		panic("invalid duration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*d+60*time.Second)
	defer cancel()
	out, err := run(ctx, os.Args[1], d, os.Args[3] == "smoke")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err = json.NewEncoder(os.Stdout).Encode(out); err != nil {
		panic(err)
	}
}
