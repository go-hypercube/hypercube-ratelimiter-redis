package redis

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	rl "github.com/go-hypercube/go-hypercube/ratelimiter"
	"github.com/go-hypercube/go-hypercube/ratelimiter/engine"
	"github.com/redis/go-redis/v9"
)

func testLimiter(tb testing.TB) *Limiter {
	tb.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		tb.Skip("set REDIS_ADDR")
	}
	client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	tb.Cleanup(func() { _ = client.Close() })
	l, e := New(client, rl.Policy{Algorithm: rl.FixedWindow, Limit: 10, Period: time.Second}, rand.Text())
	if e != nil {
		tb.Fatal(e)
	}
	return l
}

func TestFixedExpiry(t *testing.T) {
	l := testLimiter(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := "test:" + rand.Text()
	keys := []string{key}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, key := range keys {
			if err := l.client.Del(ctx, key).Err(); err != nil {
				t.Errorf("cleanup test key: %v", err)
			}
		}
	})
	// Advance only the script clock; use a fresh key at rollover as server expiry would.
	sec := time.Now().Unix() + 60
	run := func(us, cost int64) ([]int64, error) {
		script := strings.Replace(engine.FixedScript, "redis.call('TIME')", fmt.Sprintf("{%d,%d}", sec, us), 1)
		return l.client.Eval(ctx, script, []string{key}, cost, 10, 1000000).Int64Slice()
	}
	for _, tc := range []struct{ us, cost, used, applied int64 }{{0, 8, 8, 8}, {999998, 3, 8, 0}, {999999, 2, 10, 2}} {
		r, e := run(tc.us, tc.cost)
		if e != nil || len(r) != 3 || r[0] != tc.used || r[1] != tc.applied || r[2] != 1000000-tc.us {
			t.Fatal(r, e)
		}
		if got := l.client.PExpireTime(ctx, key).Val().Milliseconds(); got != (sec+1)*1000 {
			t.Fatal("expiry", got)
		}
	}
	key = "test:" + rand.Text()
	keys = append(keys, key)
	sec++
	r, e := run(0, 10)
	if e != nil || r[1] != 10 || r[2] != 1000000 {
		t.Fatal(r, e)
	}
}

func BenchmarkFixedWindow(b *testing.B) {
	for _, mode := range []string{"previous", "native"} {
		for _, keys := range []int{1, 256} {
			b.Run(fmt.Sprintf("%s/keys%d", mode, keys), func(b *testing.B) {
				l := testLimiter(b)
				l.policy.Limit = 1000000000
				ctx := b.Context()
				samples := make([]int64, b.N)
				var index atomic.Int64
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						i := index.Add(1) - 1
						k := strconv.FormatInt(i%int64(keys), 10)
						start := time.Now()
						var err error
						if mode == "native" {
							_, err = l.Allow(ctx, k, 1)
						} else {
							_, err = engine.RedisAllow(ctx, "hypercube:ratelimiter:{"+l.scope+":"+rl.Key(k)+"}", 1, l.policy, l.read, l.commit)
						}
						samples[i] = time.Since(start).Nanoseconds()
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
				b.StopTimer()
				sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
				b.ReportMetric(float64(samples[(len(samples)-1)*95/100]), "p95-ns")
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "requests/s")
			})
		}
	}
}
