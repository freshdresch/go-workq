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
| `-for` | How long to start new rounds. The default is one minute. The last round can take up to about a minute more. |

GitHub runs one minute for each push, on Linux amd64 and arm64, with the number of the run as the seed. After a change of the queue's rules, run about 10 minutes with several seeds, and once with `go run -race`. Two processes with different seeds can run at the same time.

A seed does not repeat a failure, because the timing of goroutines, the disk, and the kills differ in each run. Keep the files of a failure, and expect to need several runs to see it again.

At the end of a clean run, the program prints how often each thing happened that a check depends on. What never happened is at the end of that list, with a count of zero. After a long run, a zero can mean that a check no longer runs.

**A round in which the wall clock was set has no result.** The queue stores times of that clock, and the system can correct it at any time. If it moved by more than 1 ms at once against the monotonic clock, the program says by how much, does not judge the round, and goes on with a new one. It still reports what no clock can cause, which is a data race, a crash or a hang of a child, and a damaged store. If no round could be judged, it ends with an error. A virtual machine that corrects its clock every few seconds cannot run this program.

**A slow disk or a busy computer hides mistakes, but it must not cause a violation.** A record that waits is a violation only if the queue answered other calls quickly meanwhile. A run with few rounds or with many zeros says little. A session that does not end within 3 minutes counts as a violation, and only an extremely slow disk can cause that without a mistake of the queue.

## Files

The program makes one directory `durable-crash-random-*` in the directory for temporary files, which `TMPDIR` sets, and prints its path. It must be on a [filesystem that the queue supports](../../README.md#guarantees-and-requirements). The stores and logs of a round are in `round-N` there. The program deletes them after each round without a violation, and it deletes the directory at the end of a clean run or after Ctrl-C, which also prints how many rounds were complete. If a session had run for more than a minute at Ctrl-C, the program keeps the directory, because the session perhaps hung. If the program itself has a problem, such as a full disk when it copies a store, it prints the error and deletes the directory. A full disk that the queue meets counts as a violation. After a violation, it stops and keeps the directory, so delete it when you are done. If something kills the program itself, its directory stays too.

A child ends when the program does. Only a child that the program had stopped with SIGSTOP at that moment, to open the store beside it, can stay. `ps -ax -o pid,stat,command | grep 'child .*durable-crash-random-'` shows it with a `T` in the second column. End it with `kill -KILL` and its number.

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

Some rules are about several records, and separate checks cover them, such as the order of a serial key, skipped equal work, the bounds of a limit, and the shares of the priorities. Some of them need a moment at which only one goroutine uses the queue. Many sessions end with such a **stage**.

| File | Content |
| --- | --- |
| `main.go`, `round.go`, `launch.go` | The flags, the random choices, and the child processes |
| `clock.go` | The comparison of the two clocks |
| `covered.txt` | The names of everything that a run counts |
| `work.go` | What each record contains, which depends only on its ID and the round |
| `child*.go` | What a child does |
| `event.go` | A session and a line of the log |
| `model.go` | The states of a record, and what the queue does without a command |
| `model_commands.go` | What each command does to a record, and what `Open` does |
| `model_events.go` | How a line of the log changes the model |
| `model_store.go`, `store.go` | The comparison with the store |
| `model_keys.go`, `model_skips.go`, `model_limits.go`, `model_cancels.go`, `model_lists.go` | The checks for these features |
| `model_order.go` | The order of deliveries and the shares of the priorities |
| `model_budgets.go` | The limits of the policy, whether a refusal has a reason, and the values of a snapshot |
| `model_outcomes.go` | The counters of a session, and what `OnFailure` gets. The child checks `OnAttempt` itself |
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
4. Call `saw` where the new rule decides something, and add the name to `covered.txt`. Make sure that the count at the end of a run is not small.
5. Check that the model finds a mistake. Break the rule in the queue, run the program until it reports a violation, and undo the change.

If a state is possible only sometimes, add it. A missing state blames a correct queue, and an extra one can hide a mistake, so prefer a check of its own for a rule about several records.

## What it cannot see

- A loss of power or a crash of the system. The kernel keeps what a killed process wrote, so a missing sync goes unnoticed. The [fault tests](../sqlitefault) cover sync errors.
- Errors of the disk, and a disk without free space. The limit of the store itself is covered.
- Jumps of the wall clock, because it does not judge such a round.
- The order of deliveries while several goroutines receive, and the turns of records that were released, retried, or limited.
- A record that starts later than it could, unless it waits for about a second in a queue that has nothing else to do.
- The packages `jobs`, `metrics`, `outbox`, and `statuspage`, and periods of days, such as the default retention.
- Small mistakes in `Outcomes.Expired` and `Outcomes.ReceiptsRemoved` in some sessions, because it often has only a lower and an upper bound for them.
- An `ErrStopped` or another error of a list or of `Explain`, which the program ignores.
- Mistakes that need many records, because a round has some thousands.
- A wrong age of the backlog, because `BacklogSince` leaves out some records and can be old. The program only checks when it must be zero, when it must not, and that it is the oldest time of `BacklogByPriority`.
- Wrong values that the documentation does not define exactly.
