# Random crash test

This program looks for mistakes in the durable queue that no one thought of a test for. It starts child processes that call the queue at random from many goroutines, kills many of them at random times, and compares every record with a model of the queue's rules. It uses only the public API, and it reads the tables of the store. It is for people who change this repository.

## Run it

You need macOS or Linux, cgo, and a C compiler. From the root of the repository:

```sh
go run ./durable/internal/randomcrash -seed 1 -for 1m
```

| Flag | Meaning |
| --- | --- |
| `-seed` | Chooses the kinds of rounds and sessions. The default is 1. |
| `-for` | How long to start new rounds. The default is one minute. The last round can take about half a minute more. |

GitHub runs one minute with a fixed seed for each push. After a change of the queue's rules, run about 10 minutes with several seeds, and once with `go run -race`. Two processes with different seeds can run at the same time.

A seed does not repeat a failure, because the timing of goroutines, the disk, and the kills differ in each run. Keep the files of a failure, and expect to need several runs to see it again.

## Files

The program makes one directory `durable-crash-random-*` in the directory for temporary files, which `TMPDIR` sets, and prints its path. It must be on a [filesystem that the queue supports](../../README.md#guarantees-and-requirements). The stores and logs of a round are in `round-N` there. The program deletes them after each round without a violation, and it deletes the directory at the end of a clean run or after Ctrl-C. After a violation, it stops and keeps the directory, so delete it when you are done. If something kills the program itself, its directory stays too.

| File in `round-N` | Content |
| --- | --- |
| `store/` | The queue directory, as the last session left it |
| `copy/` | The copy that the program compared with the model |
| `NNN.json` | What session NNN had to do, with the configuration of the queue |
| `NNN.log` | What session NNN did, one JSON object for each line |

Only the last six sessions have the two files `NNN`.

## How it works

A **round** uses one store for about 14 seconds. It chooses how many serial keys, equal jobs, and limits its records have. A **session** is one child process that opens the store, works for up to about two seconds, and ends with a kill, `Close`, `Abort`, or a drain. Some sessions run an offline operation instead, such as `Resize`. The last session of a round submits almost nothing and lets the queue finish.

The child writes a line before each call (`op`) and after it (`res`), and for each delivery (`got`). A kill does not lose a line, because the kernel has it.

After each session, the parent reads the log and then a copy of the store. For each record, the **model** holds the set of all states that the record can be in. A record needs several when a call ended without a result, or when the queue can do something at any time, such as start a scheduled record that is due. Each result drops the states that do not fit it. When none is left, the queue did something that its rules do not allow, and this is a violation. After the comparison with the store, each record has one state again.

Some rules are about several records, and separate checks cover them: the order of a serial key, skipped equal work, and the bounds of a limit.

| File | Content |
| --- | --- |
| `main.go`, `round.go`, `launch.go` | The flags, the random choices, and the child processes |
| `work.go` | What each record contains, which depends only on its ID and the round |
| `child*.go` | What a child does |
| `event.go` | A session and a line of the log |
| `model.go` | The states of a record, and what the queue does without a command |
| `model_commands.go` | What each command does to a record, and what `Open` does |
| `model_events.go` | How a line of the log changes the model |
| `model_store.go`, `store.go` | The comparison with the store |
| `model_keys.go`, `model_skips.go`, `model_limits.go`, `model_cancels.go`, `model_lists.go` | The checks for these features |
| `checks.go` | Checks of a whole session, such as counters and offline operations |

## Read a violation

A violation looks like this one, from a queue with a planted mistake that allows one attempt too many. The lines are shortened here.

```text
{2 1}: fail returned decision=2 code="", but the model allows only
    {held failed=0 maximum=1 token=26 done=0 ...}
    {dead failed=1 maximum=1 endedAt=1798411957656 failure=29 done=1 ...}
    history:
    {"Time":1798411957616310000,"Kind":"op","Serial":18,"Command":"submit","Maximums":[1],...}
    {"Time":1798411957626226000,"Kind":"res","Serial":18,"Command":"submit","Decision":2}
    {"Time":1798411957647181000,"Kind":"got","Serial":26,"Maximums":[1],"Attempt":1,...}
    {"Time":1798411957656156000,"Kind":"op","Serial":30,"Command":"fail","Tokens":[26],...}
    {"Time":1798411957682148000,"Kind":"res","Serial":30,"Command":"fail","Decision":2,"Attempt":1,"At":1798411957674}
violation in session 1, files kept in /tmp/durable-crash-random-1432358740/round-1
```

It is about record 1 of producer 2. The entry allowed one attempt, and `Fail` ended that attempt. The model allows that `Fail` has not run yet (`done=0`) or that the record is dead. The result says that `Fail` was applied, but it has a time for a retry (`At`) and not `Dead`.

1. Read what the queue did, before "but the model allows only."
2. Read the states that the model allowed. They have the fields of `recordState` in `model.go`. Times are in milliseconds since 1970, and in the log in nanoseconds.
3. Read the history, which has the last lines of the log about this record. Match an `op` with its `res` by `Serial`. `Decision` is 0 for `Unknown`, 1 for `NotApplied`, and 2 for `Applied`.
4. Search `NNN.log` for the record, such as `{"Producer":2,"Sequence":17}`, to see what happened around it, also to other records of its key.
5. Decide what is wrong, the queue or the model. Compare the history with the [guide](../../README.md) and the doc comments, not with the code of the queue. If they allow what happened, correct the model.

The program prints up to three violations of a session. Start with the first one, because it often causes the others.

A child that fails prints its output, and one that hangs prints the stacks of its goroutines.

## Change the model with a rule

Change the model in the same commit as the rule.

1. If a command does something new, change `apply` in `model_commands.go`. If the queue does something by itself, change `background` in `model.go`.
2. If a record remembers something new, add a field to `recordState`, and to `storedRecord` in `store.go`. Compare the two in `matches`, and set the field in `stateOf`, both in `model_store.go`. If an operation reports it, compare it in `confirms`.
3. If an entry or a call has a new option, let the child use it, in `varyEntry` or `control` in `child_commands.go`, and log it in an `Event`.
4. Call `saw` where the new rule decides something. At the end of a clean run, the program prints these counts. Make sure that the new one is not small.
5. Check that the model finds a mistake. Break the rule in the queue, run the program until it reports a violation, and undo the change.

If a state is possible only sometimes, add it. A missing state blames a correct queue, and an extra one can hide a mistake, so prefer a check of its own for a rule about several records.

## What it cannot see

- A loss of power or a crash of the system. The kernel keeps what a killed process wrote, so a missing sync goes unnoticed. The [fault tests](../sqlitefault) cover sync errors.
- Errors of the disk, and a disk without free space. The limit of the store itself is covered.
- Jumps of the clock.
- The packages `jobs`, `outbox`, and `statuspage`, and periods of days, such as the default retention.
- Mistakes that need many records, because a round has some thousands.
- Slowness. It reports only a record that waits for about a second or more in a queue that has nothing else to do.
