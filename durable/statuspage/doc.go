// Package statuspage is a web page for people who operate a durable queue. It shows the state of
// the queue, lists its records, and says why one of them does not run. If the application allows
// it, the page also retries, drops, and cancels records. It uses no scripts and no external files.
//
// The page has no sign-in. Put the handler of [NewHandler] behind the authentication of the
// application, also on localhost. The example of NewHandler shows how. Without a sign-in, any
// website that an operator visits can read the page and change records, because it can point its
// own host name at the address of the page (DNS rebinding). The page does not check the host name.
//
// Everyone who can open the page sees the texts of errors, which hold whatever the handlers of the
// application put into them.
//
// The page shows a queue that this process has open, and it needs sqlite-wal-v2. The overview
// reads only [durable.Queue.Snapshot] and [durable.Queue.Limits], so it also works under load and
// after the queue has stopped. Every other request waits for its turn and then for the queue, for
// at most 2.5 seconds each. It answers with status 503 if the queue is too busy or has stopped.
// Only one request at a time has the turn, because its commands run between those of the
// application. The timeouts of the http.Server must limit slow clients.
//
// The address of a record is Config.Prefix + "/records/" + ID.String(), so the application can link
// to it. After the record has finished, the page says so while the queue has its receipt. For a job
// of durable/jobs with a key, jobs.KeyID returns the ID.
//
// The queue cannot know whether a worker process is healthy, or whether a handler for a kind
// exists, so the page cannot show either.
package statuspage
