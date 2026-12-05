# hypercube-ratelimiter-redis

Implements Hypercube's `ratelimiter.Limiter` for redis with all five algorithms:
fixed window, exact sliding window, approximate sliding-window counter, token
bucket, and GCRA.

Construction: `New(client, policy, namespace)`. Constructors return a limiter and error.
Use `Allow(ctx, key, cost)` for immediate weighted admission. A rejection is not
an error. Always supply operation deadlines for shared services. The caller owns
clients and databases. No background workers are started.

See [the contract and usage guide](../go-hypercube/ratelimiter/README.md) for
configuration, retry semantics, middleware, precision, and cleanup details.

Run `go test -race ./...` and `go vet ./...`. Set `REDIS_ADDR=localhost:6379` to enable real-server integration tests.

The local core module replacement is for development; pin a released core version
before publishing this module.

See [backend test commands](../go-hypercube/ratelimiter/README.md#running-the-backend-test-matrix) for the environment-variable setup. Use `-count=1` to force live checks. Unset variables skip the corresponding service; configured unreachable services fail.

Fixed windows require Redis 8.8+ and whole-millisecond periods. Each admission uses one server-time script with a bounded INCREX and an absolute window expiry.
