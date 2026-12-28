# go-workq

Go queues and worker supervision for bounded in-memory work and persistent SQLite delivery. Choose the package that owns the behavior your application needs.

| Package | Use it for |
| --- | --- |
| [`workq`](workq/README.md) | A bounded in-memory queue with blocking waits and diagnostics |
| [`runner`](runner/README.md) | Owned workers, retries, processing summaries, and shutdown |
| [`durable`](durable/README.md) | Persistent delivery, acknowledgments, retries, recovery, and queue maintenance |
| [`durable/jobs`](durable/README.md#quick-start) | Typed jobs that survive a restart, with one function for each type, retries, and shutdown |
| [`durable/worker`](durable/README.md#process-records) | A ready-made worker loop for a durable queue, with retries, time limits, and shutdown |
| [`durable/outbox`](durable/README.md#submit-jobs-with-a-database-transaction) | A relay for jobs that your application stores in its own database, in the transaction of the change that they belong to |
| [`durable/statuspage`](durable/operations.md#show-a-status-page) | A web page that shows a durable queue, says why a job does not run, and can retry, drop, and cancel jobs |
| [`durable/metrics`](durable/operations.md#export-metrics) | Metrics of a durable queue and its jobs in the format of Prometheus, without a client library |
| [`workq/wait`](workq/wait) | Public wait strategy values for queue and runner configuration |
| [`workq/diagnostics`](workq/diagnostics) | Public diagnostic settings and snapshot types |

If work must survive a restart, start with `durable/jobs`. It also fits bytes of your own and IDs that are strings or UUIDs, with a `[]byte` field and the ID as the `Key`. If your source numbers its records, use `durable` with `durable/worker`. Otherwise, use `runner`, or `workq` if you manage your own goroutines. For work that takes a microsecond or more for each item, [a plain channel is as fast](workq/README.md#when-to-use-something-else).

Imports use `github.com/freshdresch/go-workq/workq`, `github.com/freshdresch/go-workq/runner`, `github.com/freshdresch/go-workq/durable`, `github.com/freshdresch/go-workq/durable/jobs`, `github.com/freshdresch/go-workq/durable/worker`, `github.com/freshdresch/go-workq/durable/outbox`, `github.com/freshdresch/go-workq/durable/statuspage`, or `github.com/freshdresch/go-workq/durable/metrics`. The repository root contains documentation and build configuration and has no Go package. Runner callers can configure defaults with only the runner import. Explicit wait settings use `workq.WaitStrategy`, an alias of the type in `workq/wait`, and explicit diagnostics settings use `workq/diagnostics`.

If your application still imports `workq` from `github.com/freshdresch/go-data-structures`, update the import. The new package paths have different Go type identities, so old and new queue types are not interchangeable.

## Requirements and builds

The module requires Go 1.25.5 or later. Queue and runner builds support `CGO_ENABLED=0`. Durable operation requires Linux or macOS on amd64 or arm64, cgo, and a C compiler. Only one process at a time can open a queue directory. The [durable guide](durable/README.md#guarantees-and-requirements) lists the supported filesystems and the storage requirements. The [durability profile](durable/PROFILE.md) records what was qualified, and it gives [memory and disk recommendations](durable/PROFILE.md#calibration-and-provision) for the tested limits. That profile and the benchmark reports describe their recorded historical builds, which were all Linux amd64. Migration checks do not renew those qualification claims.

From the repository root, ordinary Go builds need no Bazel installation.

```sh
CGO_ENABLED=0 go build ./workq/... ./runner
CGO_ENABLED=1 go build ./durable/... ./examples/...
```

## Examples and guides

The [queue guide](workq/README.md) covers admission and waiting. The [runner guide](runner/README.md) covers processing ownership and shutdown. For persistent work, start with the [durable guide](durable/README.md) and its [example with typed jobs](examples/jobs/main.go). The [shop](examples/shop/main.go) is a small web server that shows how the features work together, with the status page and metrics. Another [example](examples/durable/main.go) uses its own bytes and IDs. The [batch example](examples/batches/main.go) processes a durable queue in batches.

```sh
go run ./examples/jobs -directory /path/on/local/disk/welcome-queue 42 43
go run ./examples/shop -directory /path/on/local/disk/shop -every 400ms
```

Use a new directory on a [supported filesystem](durable/README.md#guarantees-and-requirements). The [transactional example](examples/transactional/README.md) and [idempotency example](examples/idempotency/README.md) show how to coordinate external effects. The [lifecycle](workq/lifecycle.md), [overload](workq/overload.md), and [observability](workq/observability.md) guides link to their examples under `examples/`.

To change or verify the code, see [CONTRIBUTING.md](CONTRIBUTING.md).
