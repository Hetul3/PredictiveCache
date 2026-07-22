# Contributing

PredictiveCache is PostgreSQL-first and intentionally favors conservative,
explainable behavior over a heavier prediction architecture. Read
[`predictivecache_engineering_spec.md`](predictivecache_engineering_spec.md)
and [`MILESTONES.md`](MILESTONES.md) before changing architecture or core
behavior.

## Development

1. Create a focused branch.
2. Add or update behavior tests before changing core logic.
3. Keep foreground query paths free of synchronous model or disk work.
4. Update documentation when public APIs, configuration, metrics, or
   invalidation behavior change.
5. Run the verification commands before opening a pull request.

```sh
go test ./...
CGO_ENABLED=0 go test ./...
go test -race ./...
go vet ./...
go mod verify
./scripts/test-postgres-integration.sh
PCACHE_GO_TEST_FLAGS=-race ./scripts/test-postgres-integration.sh
```

The PostgreSQL scripts create disposable local clusters and require `initdb`
and `pg_ctl` on `PATH`. They do not require Docker.

## Pull Requests

Keep changes small enough to review. Include:

- the behavior and motivation;
- tests that demonstrate the change;
- benchmark evidence for performance claims;
- correctness implications for caching, binding, invalidation, or
  transactions;
- documentation updates for public behavior.

Do not include generated benchmark artifacts, local SQLite metadata, secrets,
or editor files.
