[![Go Reference](https://pkg.go.dev/badge/github.com/exaring/otelpgx.svg)](https://pkg.go.dev/github.com/exaring/otelpgx)

# otelpgx

Provides [OpenTelemetry](https://github.com/open-telemetry/opentelemetry-go)
instrumentation for the [jackc/pgx](https://github.com/jackc/pgx) library.

## Requirements

- go 1.25 (or higher)
- pgx v5 (or higher)

## Usage

Make sure you have a suitable pgx version:

```bash
go get github.com/jackc/pgx/v5
```

Install the library:

```go
go get github.com/exaring/otelpgx
```

Create the tracer as part of your connection:

```go
cfg, err := pgxpool.ParseConfig(connString)
if err != nil {
    return nil, fmt.Errorf("create connection pool: %w", err)
}

cfg.ConnConfig.Tracer = otelpgx.NewTracer()

conn, err := pgxpool.NewWithConfig(ctx, cfg)
if err != nil {
    return nil, fmt.Errorf("connect to database: %w", err)
}

if err := otelpgx.RecordStats(conn); err != nil {
    return nil, fmt.Errorf("unable to record database stats: %w", err)
}
```

See [options.go](options.go) for the full list of options.

### Filtering span errors

Use `WithSpanErrorFilter` to omit expected errors from spans while keeping
other errors visible. This example omits client cancellations, including wrapped errors.

```go
cfg.ConnConfig.Tracer = otelpgx.NewTracer(
    otelpgx.WithSpanErrorFilter(func(err error) bool {
        return !errors.Is(err, context.Canceled)
    }),
)
```

### Query summaries

Use `WithQuerySummaryFunc` to set the `db.query.summary` attribute, e.g. the
operation plus its target table. As recommended by the
[database span conventions](https://opentelemetry.io/docs/specs/semconv/db/database-spans/),
the summary is also used as the span name, while `db.operation.name` keeps the
plain operation. Return `""` to omit the summary for a statement.

```go
cfg.ConnConfig.Tracer = otelpgx.NewTracer(
    otelpgx.WithQuerySummaryFunc(func(ctx context.Context, sql string) string {
        return mySummarizer(sql) // e.g. "SELECT users"
    }),
)
```
