# Working on ticklease

Start with [README.md](README.md) for integration and [DESIGN.md](DESIGN.md) for concurrency semantics.
The runnable HTTP service is in [examples/web](examples/web).
The root package is a library.

## Change map

- `scheduler.go` owns registration, validation and lifecycle.
  `schema.go` defines tables, indexes and startup checks. `store.go` binds SQL and scopes transactions.
- `schedule.go` owns calendar calculation, schedule publication and the cron cursor.
- `dispatch.go` polls and fills available slots. `claims.go` handles claim, renewal and recovery transactions.
  `worker.go` runs handlers with cancellation. `queue.go` creates runs. `history.go` reads their history.
- `internal/cron` contains an adapted upstream parser. Keep its license, attribution, test cases and change notes together.
- Keep the root module compatible with Go 1.25.0 and free of external modules. Database drivers live in separate modules.

## Invariants

- Only a committed conditional update can authorize work. Never hold a database transaction while calling a handler.
- A claim increments the attempt and creates its history row atomically.
  Crashes consume the same budget as other attempts.
  A stale attempt must never change its successor, including under an identical worker ID.
- Use the database statement clock for persisted timestamps and eligibility.
  Use the local monotonic clock for elapsed time only.
  Never fall back to the host wall clock.
- Apply table prefixes through `bind` to all internal SQL, including migrations, indexes and schema checks.
  Keep unprefixed run IDs compatible with v1.0.0.
- Preserve stable run IDs, millisecond timestamps and both SQL dialects. External effects must tolerate duplicate calls.
- Changes to scheduling or persistence need regression tests. Update the public examples and design when behavior changes.

## Verification

Run these commands at the repository root.
Set `MYSQL_DSN` and `POSTGRES_DSN` to disposable databases for integration tests.
A missing variable skips that backend locally.
In CI, the [compatibility matrix](integration/README.md) requires both databases and checks the server versions.
Never commit a connection string containing real credentials.

```sh
gofmt -l .
GOPROXY=off go list -m all    # Only github.com/aweffr/ticklease
go vet ./... && go test -race -count=1 ./...
(cd examples/web && go vet ./... && go test -race -count=1 ./...)
(cd integration && go vet ./... && go test -race -count=1 -v ./...)
```

Commit subjects use `type(scope): description`, for example `fix(worker): cancel a handler on lease loss`.
Keep unrelated changes in separate commits.

## Releases

For an authorized stable release, add `releases/vX.Y.Z.md`, update the install command in the README
and use the exact commit subject `chore(release): vX.Y.Z` on main.
The [workflow](.github/workflows/test.yml) waits for every job in the Go and database matrix,
creates the tag and GitHub Release at that commit, and verifies the published tag and release.
Never move a published tag.
