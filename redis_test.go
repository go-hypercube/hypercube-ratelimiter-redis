package redis

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	rl "github.com/go-hypercube/go-hypercube/ratelimiter"
	"github.com/go-hypercube/go-hypercube/ratelimiter/ratelimitertest"
	"github.com/redis/go-redis/v9"
)

// TestIntegration checks shared budgets through independent service clients.
func TestIntegration(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("set REDIS_ADDR for real-server integration")
	}
	open := func() *redis.Client {
		t.Helper()
		client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1, DialTimeout: 5 * time.Second})
		t.Cleanup(func() { _ = client.Close() })
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if err := client.Ping(ctx).Err(); err != nil {
			t.Fatalf("Redis readiness: %v", err)
		}
		return client
	}
	first, second := open(), open()
	ratelimitertest.Run(t, func(t *testing.T, p rl.Policy) (rl.Limiter, rl.Limiter) {
		t.Helper()
		namespace := "test:" + rand.Text()
		l, err := New(first, p, namespace)
		if err != nil {
			t.Fatal(err)
		}
		other, err := New(second, p, namespace)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var cursor uint64
			for {
				keys, next, err := first.Scan(ctx, cursor, "hypercube:ratelimiter:{"+l.scope+":*}", 100).Result()
				if err != nil {
					t.Errorf("scan test namespace: %v", err)
					return
				}
				for _, key := range keys {
					if err = first.Del(ctx, key).Err(); err != nil {
						t.Errorf("cleanup test key: %v", err)
					}
				}
				cursor = next
				if cursor == 0 {
					break
				}
			}
		})
		return l, other
	})
}
