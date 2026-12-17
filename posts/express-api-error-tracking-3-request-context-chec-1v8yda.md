# Express API Error Tracking: 3 Request Context Checks Explained

For Express API error tracking, retain request context and the original stack trace independently of the application release before rolling back a customer support service. The deciding constraint is whether the responder can reconstruct the failed operation after the old application version is serving traffic again.

Short answer: for Node.js and Express error tracking, capture request context and the original stack trace at the error boundary, distinguish an unhandled rejection from a handled request failure, and preserve the release identifier with the evidence. Gate rollback on three checks: the failing release remains identifiable, the support operation remains traceable, and repeated evidence delivery cannot create duplicate records.

Preserve the evidence.

## How should an Express API capture error context before rollback?

Consider a hypothetical customer support operation that assigns a ticket to an agent. A responder needs to determine which request attempted the assignment, which release executed it, and whether a retry represents another delivery of the same operation. A stack trace helps locate the failure, but without the release and correlation fields it cannot establish that sequence. The following field choices are a proposed incident record, not a framework-defined schema. Keep an event identifier, request identifier, support operation identifier, release identifier, failure kind, observed timestamp, and stack trace. Give each a separate job. The event identifier identifies one captured failure; the operation identifier joins the original assignment and any subsequent attempts. A retry of evidence delivery reuses the event identifier. A new application attempt receives its own event identifier, even when it belongs to the same support operation.

For an illustrative record, use request `req-42`, operation `assign-17`, release `release-b`, and event `evt-91`. Rolling back to `release-a` must not rewrite that record's release field. Otherwise, a later investigation can incorrectly attribute the original failure to the code now running. Keep the historical record stable while deployment state changes around it.

A receipt is evidence of storage. It is not evidence that the ticket assignment succeeded.

Exclude ticket text, authorization headers, and customer contact details from the proposed envelope. Retaining more context can improve diagnosis, but it also expands the sensitive material responders must protect. Prefer opaque correlation identifiers and an explicit field allowlist; inspect stack traces for sensitive values before persistence as well.

## Separate request failures from process failures

Express error handling and process-level failure handling have different responsibilities. In Express 5, a rejected promise returned by a route handler is forwarded to error handling automatically; earlier versions need explicit forwarding for asynchronous failures. Verify the deployed major version before deciding where capture belongs. A rejection handled through that request path should not be relabeled as an unhandled rejection merely because its origin was asynchronous.

The distinction affects the incident narrative.

Capture request context while the request boundary still owns it. Preserve the original error stack rather than creating a replacement error at the collector, which would describe the collection path. If the response has already started, account for the framework's headers-sent behavior when delegating error handling; an evidence write does not make another response safe. The framework's error-handling documentation describes that boundary.

Process-level capture is a last opportunity to preserve diagnostics. Node.js documents that normal operation should not resume after an uncaught exception; arrange external supervision and treat the process as needing replacement. The `uncaughtExceptionMonitor` event can observe an uncaught exception without overriding the default crash behavior. An asynchronous network submission from a dying process is not a durable delivery guarantee.

Unhandled rejection behavior also depends on runtime options and installed handlers. Record those settings in the deployment runbook. Don't assume a request identifier exists for a detached background task: explicitly propagate the support operation identifier into scheduled work or record the missing linkage. A fabricated association is worse than a visible gap.

## Make evidence acceptance idempotent

Use a collector whose persistence lifecycle is independent of application rollback. The minimum contract is small: validate the allowlisted envelope, atomically store it if its identifier is new, and acknowledge only after the store has committed. A client that loses the acknowledgment can retry with the same identifier. This narrows duplicate evidence; it does not make the underlying ticket assignment idempotent. That operation needs its own deduplication contract.

The Go example below defines the receiving boundary for the proposed envelope. It is deliberately separate from the JavaScript request hooks discussed above. `PutOnce` is an application-defined storage interface: its implementation must enforce uniqueness and commit before returning success. The boolean distinguishes a new record from a replay, and both receive the same successful acknowledgment.

```go
package evidence

import (
    "context"
    "encoding/json"
    "net/http"
)

type Event struct {
    ID        string `json:"event_id"`
    Request   string `json:"request_id"`
    Operation string `json:"operation_id"`
    Release   string `json:"release_id"`
    Kind      string `json:"kind"`
    Observed  string `json:"observed_at"`
    Stack     string `json:"stack"`
}

type Store interface {
    // Commit before returning; identical replays succeed without another row.
    // Reject an existing ID with different content.
    PutOnce(context.Context, Event) (created bool, err error)
}

func Receiver(store Store) http.HandlerFunc {
    return func(w http.ResponseWriter, r *http.Request) {
        if r.Method != http.MethodPost {
            w.Header().Set("Allow", http.MethodPost)
            http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
            return
        }
        defer r.Body.Close()
        r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
        var e Event
        if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
            http.Error(w, "invalid event", http.StatusBadRequest)
            return
        }
        if e.ID == "" || e.Release == "" || e.Kind == "" {
            http.Error(w, "missing identity", http.StatusBadRequest)
            return
        }
        if _, err := store.PutOnce(r.Context(), e); err != nil {
            http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
            return
        }
        w.WriteHeader(http.StatusNoContent)
    }
}
```

The 64 KiB request limit is an illustrative policy, not a measured sizing result. Decide whether truncated stacks remain useful before choosing a production limit. The example only checks fields needed for minimal event identity; authentication, timestamp validation, failure-kind validation, redaction, and durable storage remain explicit requirements for the surrounding service. Request and operation identifiers may be absent for process failures, so making them universally mandatory would discard precisely the records needed during a crash.

There is a trade-off at acknowledgment. Waiting for a commit adds storage latency to evidence acceptance, while acknowledging before persistence allows an accepted record to disappear. For rollback evidence, choose the committed boundary. Keep that wait out of a dying process's shutdown assumptions, and define bounded buffering and backpressure separately for ordinary request traffic.

## Verify the failure path before changing traffic

Test the complete path with synthetic support identifiers and no customer content. Send a handled route error, a rejected asynchronous route operation, and a process failure in an isolated instance. Check the expected classification against the deployed runtime configuration. Then verify that the stored stack belongs to the failing application release, rather than the collector or the replacement process. These are behavior checks, not promises that every crash can deliver a final network message.

Replay `evt-91` after dropping its acknowledgment. Expect one stored event. Send a different event identifier for another attempt at `assign-17`; expect a separate record joined by the operation identifier. Finally, submit conflicting content under `evt-91` and verify that the original record remains unchanged. A uniqueness constraint without a defined conflict policy can silently erase the distinction between an honest retry and a producer defect.

Keep identifiers in event records. For metrics, use bounded dimensions such as failure kind or acceptance outcome; request and operation identifiers create unbounded label sets. The metric naming guidance in References explains the cardinality concern. Use the log severity vocabulary consistently, too: RFC 5424 defines severity levels, but it does not decide which application event should page a responder. Tie paging to the support operation's impact and the evidence delivery path's condition.

## Roll back code while retaining the incident record

Before rollback, check the three conditions introduced above against a stored synthetic record: release attribution survives, request-to-operation correlation survives, and delivery replay remains idempotent. If any check fails, preserve available diagnostics and involve the incident owner before treating the rollback as a complete recovery procedure. Restoring traffic and reconstructing the incident are separate operational outcomes.

Keep the collector compatible with both the outgoing and restored application envelope. Avoid coupling a rollback to deletion of historical records or a destructive schema reversal. The additional compatibility work has a cost in maintenance and storage, but it protects the evidence needed to explain what happened to a customer's ticket. Set retention according to the support investigation window and data policy, rather than allowing a deployment cleanup to decide it accidentally.

After the rollback, reconstruct `assign-17` from the retained evidence and check the actual ticket state through the application's authoritative records. Error capture alone cannot prove whether a side effect committed before a response failed. Require that distinction in the incident review before deciding to replay the operation.

A quiet dashboard is insufficient. Close the incident when service behavior is verified and the evidence still explains the failed operation.

## References

- https://expressjs.com/en/guide/error-handling.html
- https://nodejs.org/api/process.html
- https://pkg.go.dev/net/http
- https://pkg.go.dev/encoding/json
- https://prometheus.io/docs/practices/naming/
- https://datatracker.ietf.org/doc/html/rfc5424
