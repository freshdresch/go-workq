# Contributing

This file is for people who change the module. To use it, read the [README](README.md).

## Dependencies

The ring engines remain in `github.com/freshdresch/go-data-structures`. The module pins `v0.1.0`. `workq` checks its settings itself and returns errors of its own, so callers never depend on an error of the rings. The [durability profile](durable/PROFILE.md#dependencies-and-build-flags) lists the pinned SQLite driver and its build flags.

## Storage format

The format of a store, `sqlite-wal-v1`, can change freely until the first release tag. A store of a development build then has to be deleted.

After the first tag, a change of the format needs all of these:

- A new schema version, stored in the transaction that makes the change. The [profile](durable/PROFILE.md#retries) says why.
- A way to upgrade the stores of each released version.
- A store of each released version as test data, and a test that upgrades it.
- A release note that says whether the change breaks something, such as an older release that can no longer open the store.

The schema version is the only version number to raise. The store also has a format version and an accounting version, which both stay at 1. A format that an upgrade in place cannot reach needs a new name instead. Do not use `sqlite-wal-v2`, because development builds wrote stores with that name.

## Local verification

Run the ordinary tests and the durable fault tests:

```sh
go test ./...
go test -tags=durable_faulttest ./durable/...
```

The [random crash test](durable/internal/randomcrash/README.md) kills processes that use a durable queue at random and compares every record with a model of the queue's rules. A change of these rules also changes the model, in the same commit. Such a change needs about 10 minutes with several seeds without a violation, on macOS and on Linux, and one run with the race detector. Each command below takes about three minutes.

```sh
go run ./durable/internal/randomcrash -seed 1 -for 3m
go run -race ./durable/internal/randomcrash -seed 2 -for 3m
```

Run the bounded migration checks through [scripts/verify-migration.sh](scripts/verify-migration.sh). Set `WORKQ_VERIFY_SCRATCH` to an absolute persistent scratch directory outside the checkout. The script keeps temporary files and caches there. It requires Bash and GNU timeout. Each mode stops on its first failure and has a 15-minute overall limit.

```sh
export WORKQ_VERIFY_SCRATCH=/path/to/persistent/workq-verification
bash scripts/verify-migration.sh go
bash scripts/verify-migration.sh bazel
bash scripts/verify-migration.sh lint
```

| Mode | Coverage |
| --- | --- |
| `go` | Root and benchmark compile/link, exact queue/runner/durable/example smoke tests, non-cgo queue/runner, one Python fixture check |
| `bazel` | Root libraries/examples and ordinary/fault test builds, then four exact smoke tests |
| `lint` | Formatting checks and lint for root packages and the separate benchmark module |

Use Bazelisk for optional Bazel builds. The repository retains Bazel 9.3.1, rules_go 0.63.0, and Gazelle 0.52.2. `//:libraries` and `//:examples` collect public targets. Benchmark code is excluded from Bazel and has its own [Go module and guide](benchmark/README.md).

The script limits Go concurrency to two processes and one build package at a time. Bazel uses two jobs and one local test job. Builds have 300-second limits. Selected tests have 60-second internal and 120-second external limits. Lint has a 120-second limit per command.

Migration acceptance also requires source/hash accounting, and separate external consumers for default runner, both explicit configuration styles, direct queue use, and durable persistence. These checks use migration evidence outside the repository and are not part of the reusable script. Run verification commands sequentially and keep their combined active execution within 15 minutes during migration.

Crash and fault stress matrices, resource qualification, fuzzing, and performance campaigns remain separate release qualification.

GitHub runs the workflows for [Linux](.github/workflows/test.yml) and [macOS](.github/workflows/macos.yml) on every push and on pull requests from forks. It sometimes has no free Mac and then cancels that run. Linux x64, Linux arm64, and macOS arm64 run vet, all tests, and the durable fault tests, and the arm64 jobs also test `workq` and `runner` without cgo. Both Linux jobs also run the random crash test for one minute. Linux x64 also runs lint and the race detector, tests and lints the benchmark module, and scans for known vulnerabilities. The scan and one more job with all tests use the newest Go version, and all others use the oldest supported one.
