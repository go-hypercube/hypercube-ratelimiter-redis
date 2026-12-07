// Package redis implements shared rate limiting with atomic scripts.
package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	rl "github.com/go-hypercube/go-hypercube/ratelimiter"
	"github.com/go-hypercube/go-hypercube/ratelimiter/engine"
	"github.com/redis/go-redis/v9"
)

// Limiter borrows a client; the caller owns its lifecycle.
type Limiter struct {
	client redis.UniversalClient
	policy rl.Policy
	scope  string
}

// New binds a policy and namespace to a borrowed client.
func New(client redis.UniversalClient, p rl.Policy, namespace string) (*Limiter, error) {
	p, err := p.Normalize()
	if err != nil {
		return nil, err
	}
	if p.Algorithm == rl.FixedWindow && p.Period%time.Millisecond != 0 {
		return nil, fmt.Errorf("%w: fixed_window requires whole milliseconds", rl.ErrInvalidPolicy)
	}
	if client == nil {
		return nil, fmt.Errorf("ratelimiter: nil client")
	}
	return &Limiter{client: client, policy: p, scope: p.Scope(namespace)}, nil
}

// Allow atomically admits a weighted request. It never retries transport errors.
func (l *Limiter) Allow(ctx context.Context, key string, cost int64) (rl.Result, error) {
	storageKey := "hypercube:ratelimiter:{" + l.scope + ":" + rl.Key(key) + "}"
	if l.policy.Algorithm == rl.FixedWindow {
		if cost <= 0 {
			return rl.Result{}, rl.ErrInvalidCost
		}
		if err := ctx.Err(); err != nil {
			return rl.Result{}, err
		}
		cmd := &admissionCmd{redis.NewCmd(ctx, "eval", engine.FixedScript, 1, storageKey, cost, l.policy.Limit, l.policy.Period.Microseconds())}
		if err := l.client.Process(ctx, cmd); err != nil {
			return rl.Result{}, fmt.Errorf("fixed_window INCREX requires Redis 8.8+: %w", err)
		}
		reply, err := cmd.Int64Slice()
		if err != nil {
			return rl.Result{}, fmt.Errorf("fixed_window INCREX requires Redis 8.8+: %w", err)
		}
		return engine.FixedResult(reply, l.policy.Limit, cost)
	}
	return engine.RedisAllow(ctx, storageKey, cost, l.policy, l.read, l.commit)
}

var _ rl.Limiter = (*Limiter)(nil)

func (l *Limiter) read(ctx context.Context, key string) (string, int64, error) {
	a, e := l.client.Eval(ctx, engine.ReadScript, []string{key}).Slice()
	if e != nil {
		return "", 0, e
	}
	if len(a) != 3 {
		return "", 0, fmt.Errorf("invalid script result")
	}
	raw, ok := a[0].(string)
	if !ok {
		return "", 0, fmt.Errorf("invalid state result")
	}
	now, e := engine.ParseTime(fmt.Sprint(a[1]), fmt.Sprint(a[2]))
	return raw, now, e
}

// admissionCmd disables go-redis transport retries for a state-changing command.
type admissionCmd struct{ *redis.Cmd }

// NoRetry preserves uncertain write outcomes instead of replaying admission.
func (*admissionCmd) NoRetry() bool { return true }

func (l *Limiter) commit(ctx context.Context, key, old, next string, expires int64) (bool, error) {
	cmd := &admissionCmd{redis.NewCmd(ctx, "eval", engine.CommitScript, 1, key, old, next, strconv.FormatInt(expires, 10))}
	if err := l.client.Process(ctx, cmd); err != nil {
		return false, err
	}
	n, err := cmd.Int64()
	return n == 1, err
}
