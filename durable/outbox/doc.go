// Package outbox copies records from an outbox table in the application's database to a durable
// queue. The application writes each record into the table in the same transaction as its own
// change, so that both happen or neither does. [Run] is the relay between the two. It needs no
// database driver, because the application implements [Source] over its table with a few SQL
// statements. For the typed jobs of durable/jobs, use its Queue.RelayOutbox in place of Run. The
// example of Run has a complete source for SQLite, which is tested. The guide durable/README.md in
// the repository also shows what differs for Postgres, what to check for another database, and the
// statements for old rows and restores.
//
// # Rules for the application
//
// The package cannot check the rules under the headings below. Breaking one can lose, repeat, or
// reorder records.
//
// # Rows
//
//   - Write the row and the change in one transaction. Otherwise, a crash can keep only one of
//     them.
//   - Never use an ID twice for the life of the queue, because the queue takes a second record
//     with an old ID for a repeat and drops it. Make producer and sequence unique in the table, and
//     give each table a producer of its own, because two tables number their rows alike. In
//     SQLite, declare the sequence AUTOINCREMENT, or SQLite can use the number of a deleted row
//     again. After a restored backup, a recreated table, a reset sequence, or a failover to a
//     replica that lagged, use a new producer for new rows.
//   - Never change a row after its commit, except for its mark, and return the stored codec,
//     payload, and serial key from Unsettled. If a new release encoded them differently, the queue
//     would refuse a row whose record it already has.
//   - If you use durable.Entry.RunAt, store the time in the row, and return the same one each time.
//     The queue keeps the first one that it gets, and a time made from the clock in Unsettled can
//     differ after a crash.
//
// # Database
//
//   - Have the database sync its commits. Otherwise, a power loss can keep the record and lose the
//     change. In SQLite, use WAL with synchronous=FULL, because the driver mattn/go-sqlite3
//     selects NORMAL by default. On macOS, also set fullfsync, or the data can stay in the cache
//     of the drive. In Postgres, synchronous_commit must not be off.
//   - Put constraints into the schema, so that Unsettled can decode every row. A row that it
//     cannot decode stops the relay.
//
// # Queues and relays
//
//   - Relay each row to one queue only, with one relay at a time for each table. Two queues would
//     both run a record, because each has its own receipts, and two relays can reorder rows. Only
//     one process can open a queue, so processes that share a table have different queues, and the
//     table needs a column that names the queue. A lock in the database does not replace the
//     column, because a process that takes over the lock has another queue and would run the
//     unsettled rows again.
//   - If urgent rows must not wait behind the backlog of the table, use a table and a Run for each
//     priority. The tables can share a queue, but each needs its own producer, and the order of a
//     serial key does not hold across tables.
//
// # Order
//
//   - If you use durable.Entry.SerialKey, return the rows of each key in the right order. In
//     SQLite, numbers from an insert follow the commits, because there is only one writer. In
//     Postgres, they do not. There, first lock what the key stands for, such as the row of the
//     account, which must exist, then insert into the outbox, and hold the lock until the commit.
//     Keep the cache of the sequence at 1, its default, because sessions that cache numbers use
//     them out of order.
//   - Select unsettled rows by their mark, never by a number above the last one, because a row
//     with a lower number can commit later.
//
// # Refused rows
//
//   - Keep refused rows, and raise an alert. A refusal depends on the queue as it is now, such as
//     on its MaxPayload. [Result] says what to do for each reason. A refused row does not stop the
//     later rows of its serial key. To stop there instead, return an error from Settle for it,
//     which stops the whole relay.
//   - Do not call RetireThrough with a number at or above that of a row that is unsettled or that
//     an open transaction can still commit, because the queue then refuses the row.
//
// # Retention and restores
//
//   - Set durable.Config.ReceiptRetention, 7 days by default, longer than the database can be away
//     after a crash. If a row is settled only after the receipt of its record is gone, the record
//     runs again.
//   - Mark settled rows with the time, and keep them until they are older than the oldest backup of
//     the queue that you would restore. After a restore of the queue, make the rows unsettled again
//     that were settled since the backup, because the queue does not have their records. Allow for
//     clocks that differ or were set back, because one row too few loses a record.
//   - After a restore of the application's database, expect repeated records. Rows that are
//     unsettled in the backup are submitted again under their old IDs, and their records run again
//     if the receipts are gone. The queue also keeps records whose change the restore removed.
package outbox
