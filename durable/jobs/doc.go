// Package jobs runs typed jobs that survive a restart. A job is a Go type with a kind, and a
// function handles each kind. The jobs are stored in a durable queue, which [Queue.Durable]
// returns for everything that this package does not cover. The example shows the calls. In the
// repository, examples/jobs is a complete program, and the guide durable/README.md explains the
// operation of a store.
//
// A job can run more than once, such as after a crash between its effect and the report to the
// queue, so its effect must be safe to repeat. Give the destination the text of Job.ID as an
// idempotency key.
//
// [HandleWith] sets the limit, the priority, the attempts, and FreeSerialKeyWhenDead for all jobs
// of a kind, so that no submission can forget them. [Queue.RelayOutbox] does the same for jobs from
// an outbox table.
//
// [Queue.Schedule] runs a job at each time of a rule, such as every night, also across restarts.
// [Queue.SetSchedule] and [Queue.RemoveSchedule] change the schedules while the program runs.
//
// # Changing a type
//
// Stored jobs outlive a release, so add fields, but do not rename them, reuse their names, or
// change their types. Keep the function of an old kind until its jobs and its unsettled outbox rows
// are gone. An older release drops the fields that it does not know. Give each new field omitzero
// or omitempty, and leave it at zero for work from before. A field that is set changes the bytes,
// so Options.SkipIfWaiting does not match older jobs, and a repeated Options.Key returns
// [durable.ErrConflict]. The example SubmitFromAJob handles that. encoding/json replaces invalid
// UTF-8 in strings.
package jobs
