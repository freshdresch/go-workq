# go-workq

Go queues and worker supervision for bounded in-memory work and persistent SQLite delivery. Choose the package that owns the behavior your application needs.

| Package | Use it for |
| --- | --- |
| [`workq`](workq/README.md) | A bounded in-memory queue with blocking waits and diagnostics |
| [`runner`](runner/README.md) | Owned workers, retries, processing summaries, and shutdown |
| [`durable`](durable/README.md) | Persistent delivery, acknowledgments, retries, recovery, and queue maintenance |
| [`durable/worker`](durable/README.md#process-records) | A ready-made worker loop for a durable queue, with retries, time limits, and shutdown |
| [`durable/outbox`](durable/README.md#submit-jobs-with-a-database-transaction) | A relay for jobs that your application stores in its own database, in the transaction of the change that they belong to |
| [`workq/wait`](workq/wait) | Public wait strategy values for queue and runner configuration |
| [`workq/diagnostics`](workq/diagnostics) | Public diagnostic settings and snapshot types |

If work must survive a restart, use `durable` with `durable/worker`. Otherwise, use `runner`, or `workq` if you manage your own goroutines.

Imports use `github.com/freshdresch/go-workq/workq`, `github.com/freshdresch/go-workq/runner`, `github.com/freshdresch/go-workq/durable`, `github.com/freshdresch/go-workq/durable/worker`, or `github.com/freshdresch/go-workq/durable/outbox`. The repository root contains documentation and build configuration and has no Go package. Runner callers can configure defaults with only the runner import. Explicit queue settings can use workq's aliases or its public wait and diagnostics packages.

If your application still imports `workq` from `github.com/freshdresch/go-data-structures`, update the import. The new package paths have different Go type identities, so old and new queue types are not interchangeable.

## Requirements and builds

The module requires Go 1.25.5 or later. Queue and runner builds support `CGO_ENABLED=0`. Durable operation requires Linux or macOS on amd64 or arm64, cgo, and a C compiler. Only one process at a time can open a queue directory. The [durable guide](durable/README.md#guarantees-and-requirements) lists the supported filesystems and the storage requirements. The [durability profile](durable/PROFILE.md) records what was qualified, and it gives [memory and disk recommendations](durable/PROFILE.md#calibration-and-provision) for the tested limits. That profile and the benchmark reports describe their recorded historical builds, which were all Linux amd64. Migration checks do not renew those qualification claims.

From the repository root, ordinary Go builds need no Bazel installation.

```sh
CGO_ENABLED=0 go build ./workq/... ./runner
CGO_ENABLED=1 go build ./durable/... ./examples/...
```

## Examples and guides

The [queue guide](workq/README.md) covers admission and waiting. The [runner guide](runner/README.md) covers processing ownership and shutdown. For persistent work, start with the [durable guide](durable/README.md) and its [runnable example](examples/durable/main.go). The [batch example](examples/batches/main.go) processes a durable queue in batches.

```sh
go run ./examples/durable -directory /path/on/local/disk/demo-queue
```

Use a new directory on a [supported filesystem](durable/README.md#guarantees-and-requirements). The [transactional example](examples/transactional/README.md) and [idempotency example](examples/idempotency/README.md) show how to coordinate external effects. The [lifecycle](workq/lifecycle.md), [overload](workq/overload.md), and [observability](workq/observability.md) guides link to their examples under `examples/`.

To change or verify the code, see [CONTRIBUTING.md](CONTRIBUTING.md).
