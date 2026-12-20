# Embedded cron parser

Derived from [robfig/cron v3.0.1](https://github.com/robfig/cron/tree/v3.0.1).
The original copyright notice and MIT terms are in [LICENSE](LICENSE).
Retain them when redistributing this code.

- The source module is `github.com/robfig/cron/v3 v3.0.1`, checksum `h1:WdRxkvbJztn8LMz/QEvLN5sBU+xKpSqwwUO1Pjr4qDs=`.
- Imported `parser.go`, `spec.go`, `constantdelay.go` and their tests.
  The `Schedule` interface comes from `cron.go`.
  No upstream runner, job wrappers or logger are included.
- Local changes reject empty list elements, malformed wildcard ranges and incomplete zone prefixes.
  The calendar search rechecks local fields at zone transitions and handles the eight-year leap-day gap across 2100.
  See `regression_test.go`.
- The public API accepts five fields and descriptors.
  Configure time zones via `Job.TimeZone`.
  The configurable parser remains internal for compatibility with upstream tests.

To refresh the source, verify the upstream module checksum, diff the three source files and their tests,
review local changes, and run `go test -race ./...` from the repository root.
