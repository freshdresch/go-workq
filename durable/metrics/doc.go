// Package metrics exports what a durable queue does, in the text format of Prometheus: how much
// waits and since when, what runs, what fails, how long the attempts of each kind take, and how
// full the store is. Prometheus, the OpenTelemetry Collector, and Grafana Alloy read this format.
//
// [NewHandler] answers a scrape, and [Collect] returns the same values for an adapter to another
// library. Both read cached values, so they never wait for the queue. A [Recorder] counts and times
// the attempts of each kind.
//
// The guide durable/operations.md lists the metrics and has tested alerts. The names of kinds and
// limits are in the metrics, but no payloads and no IDs.
package metrics
