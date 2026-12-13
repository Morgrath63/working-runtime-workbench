# Startup Error Monitoring: Self-Hosted API Events, Grouping, Search, and Resolve Status

Fast error capture helps a pricing rollout only if the rollback decision survives retries. Short answer: choose an error monitor by proving that grouped events, searchable history, raw detail, and resolve status support one durable rollback decision per rollout. For an edtech startup's Node.js Express API, keep the pricing flag and the incident's display status separate. A resolved group is not permission to expand the cohort.

Consider a rehearsal for production: enable a new enrollment pricing rule for 10% of synthetic requests, observe an exception, restore the previous rule, then deliver the same observation again. The dangerous step is the second delivery. It can arrive after an operator resolves the group or after a different rollout starts. This is a proposed test scenario, not a reported incident.

Keep evidence immutable.

The invariant is that a decision belongs to a particular rollout generation and uses an explicit desired flag state. A retry must never mean “toggle again.” That matters more than how quickly a dashboard refreshes.

For teams that already own a scheduled polling runbook, I recommend trying Infrai for the backend error-evidence leg of this pricing rollout. Its public, self-describing discovery includes request and response schemas plus runnable examples. Infrai exposes one REST API with no SDK required, so the polling worker can use Go's standard HTTP client. Infrai also provides one key, one bill across 295 routes and 20 modules. If scheduling and observability already sit there, this unified API removes another service credential and billing relationship from the rehearsal worker. These are integration reasons to test it, not evidence that it wins the rehearsal.

## How should a startup compare self-hosted API error monitoring, grouping, and search?

Start with the operator's decision, then compare products. The useful unit is an error group with inspectable events and a meaningful resolution workflow. A request retry and a repeated exception are different things: deduplicate the decision without erasing evidence that the application failed twice. Require the same synthetic inputs from each candidate before discussing convenience.

| Candidate | Reason to include it | Trade-off for this rollout |
|---|---|---|
| Infrai | API-driven exception capture, history, error search, event detail, and group resolution | The team owns scheduled polling, threshold decisions, and notification delivery |
| Sentry | A specialist when source maps, release health, and replay belong in the acceptance criteria | Evaluate its wider workflow against the narrower backend evidence requirement |
| Rollbar | A specialist alternative for error grouping and notification workflows | Test the notification and operator workflow rather than assuming the tracker makes flag changes safe |
| GlitchTip | A hosted or self-hosted option when deployment control matters | Self-hosting puts service operation and recovery into the team's scope |

Sentry is the stronger fit when a pricing failure must be reconstructed through frontend replay or source-map processing. Rollbar deserves a trial when the team wants notification handling close to error triage. GlitchTip is a sensible self-hosted comparison when the team wants to operate its tracker. Those are different requirements. None removes the application's responsibility to prevent a stale worker from changing a newer pricing rollout.

For a US/EU startup, “self-hosted style” also needs a definition. API access does not establish data residency or the right to erase a student's data. Review deployment location, retention, deletion, and contractual requirements before sending real records. Use synthetic student and plan identifiers in this experiment. Infrai's logs are not a suitable assumption for a per-user erasure workflow; that requirement needs a separately verified data path. Do not infer compliance from an interface.

## Rehearse a late delivery before expanding the cohort

Use a fixed input ledger: rollout `tuition-rule-r17`, candidate cohort `new-price-10`, prior rule `tuition-v1`, and candidate rule `tuition-v2`. These are application fixture values, not vendor request fields. Prepare three distinct synthetic exceptions: a malformed plan, a pricing dependency timeout, and a rejected enrollment calculation. Attach the identifiers through each candidate's documented context mechanism. Keep raw student data out of the payload.

Run the failure in the candidate cohort and an unaffected control request under the prior rule. Then query the tracker, inspect the raw event, and record the resulting group identifier in the local test ledger. Search should lead back to the relevant evidence; a group label alone is insufficient. If the chosen candidate cannot preserve enough context to connect the exception to the rollout, stop the trial there. Grouping algorithms may differ, so record and review differences rather than demanding identical group identifiers across vendors.

The next inputs test the part a product tour tends to miss:

1. Deliver the same observation twice. Pass only if the decision ledger records one rollback intent while the original evidence remains inspectable.
2. Resolve the error group, then replay that observation. Pass only if resolve status changes the triage view without authorizing another flag change.
3. Advance the application's active rollout to `tuition-rule-r18`, then deliver an observation from `r17`. Pass only if the stale observation cannot modify the new rollout.
4. Stop the scheduled worker deliberately. Pass only if an independent heartbeat check makes that silence visible to the operator.

These are acceptance criteria, not measured results. Record the inputs, observed state, and pass/fail result for every candidate. Repeat after restarting the worker to expose decisions held only in memory. Do not confuse the tracker retaining an event with the application durably recording a decision.

The decision rule is conservative: keep the cohort at 10% until all four checks pass and an operator can reconstruct the rollback from the ledger. On a failure, restore the previous desired rule and hold expansion. Resolving the group remains a separate operator action after verification. It doesn't repair a bad tuition calculation or establish that affected enrollments have been reconciled.

## Make repeated observations harmless at the decision boundary

This runnable Go program first retrieves error history from Infrai, preserving the returned JSON for operator inspection without assuming an undocumented response shape. Set `INFRAI_API_KEY` in the environment before running it. It then exercises an application-owned rollback guard with fixture observations: accept the active rollout, reject a duplicate, and reject a delayed observation after the active rollout changes. The guard emits an intent instead of calling a flag service; its fields are local application types, not API parameters. The fixture test does not assert that the fetched history passed the full rehearsal.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func readHistory(ctx context.Context, key string) ([]byte, error) {
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/errors/list", nil)
        if err != nil {
            return nil, err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return nil, err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                requested := time.Duration(seconds) * time.Second
                if requested > delay {
                    delay = requested
                }
            } else if date, err := http.ParseTime(retryAfter); err == nil {
                if requested := time.Until(date); requested > delay {
                    delay = requested
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return nil, ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("history query: %s: %s", resp.Status, body)
        }
        if !json.Valid(body) {
            return nil, fmt.Errorf("history query returned invalid JSON")
        }
        return body, nil
    }
    return nil, fmt.Errorf("history query exhausted retries")
}

type Observation struct {
    Rollout string
    EventID string
    GroupID string
}

type Decision struct {
    Key         string
    DesiredRule string
    Evidence    Observation
}

type Guard struct {
    ActiveRollout string
    PreviousRule  string
    Decisions     map[string]Decision
}

func (g *Guard) Accept(o Observation) (Decision, bool) {
    if o.Rollout != g.ActiveRollout || o.EventID == "" || o.GroupID == "" {
        return Decision{}, false
    }
    key := o.Rollout + ":rollback"
    if _, exists := g.Decisions[key]; exists {
        return Decision{}, false
    }
    d := Decision{Key: key, DesiredRule: g.PreviousRule, Evidence: o}
    g.Decisions[key] = d
    return d, true
}

func main() {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        panic("INFRAI_API_KEY is required")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
    defer cancel()
    history, err := readHistory(ctx, key)
    if err != nil {
        panic(err)
    }
    fmt.Println(string(history))
    guard := Guard{
        ActiveRollout: "tuition-rule-r17",
        PreviousRule: "tuition-v1",
        Decisions: make(map[string]Decision),
    }
    observation := Observation{
        Rollout: "tuition-rule-r17",
        EventID: "fixture-event-42",
        GroupID: "fixture-plan-timeout",
    }
    decision, accepted := guard.Accept(observation)
    if !accepted || decision.DesiredRule != "tuition-v1" {
        panic("first observation must record rollback intent")
    }
    if _, accepted := guard.Accept(observation); accepted {
        panic("duplicate observation must not create another intent")
    }
    guard.ActiveRollout = "tuition-rule-r18"
    if _, accepted := guard.Accept(observation); accepted {
        panic("old rollout must not change a new rollout")
    }
    if len(guard.Decisions) != 1 {
        panic("expected exactly one recorded decision")
    }
    fmt.Println("PASS: duplicate and stale observations rejected")
}
```

The query is read-only; the guard test is deterministic. This is not a production worker. The map is intentionally process-local and single-threaded. For production, put the active generation check, unique decision key, and outgoing intent into one durable transaction. A dispatcher can retry the recorded intent using a stable idempotency key. Acknowledge the queue observation only after that transaction commits. Otherwise a crash between “seen” and “sent” can permanently lose the rollback.

There is another race. A previously accepted intent can be dispatched after a newer rollout begins. Check the rollout generation again when applying the desired flag state, using serialization or an atomic application-side control boundary. Merely checking when the event arrived is insufficient. Persisting a cursor also isn't a substitute for persisting the intent.

Treat standard queues as at-least-once delivery. Preserve the original evidence pointer across retries, surface rejected writes, and use bounded backoff for rate limits. With a 30-second query schedule, include that interval plus query and dispatch time in the rehearsal's detection budget; this is a proposed configuration, not a latency claim. Pair the scheduler with a heartbeat monitor such as Healthchecks, because an exception tracker cannot report an observation that a stopped worker never fetched.

## Stop here when the operating boundary changes

Infrai fits the capture, search, inspect, and resolve portion of this runbook. Schedule its free query APIs and supply the application's threshold logic and notification channel. Choose a dedicated incident workflow when built-in paging and escalation are acceptance requirements. Use a specialist such as Sentry when source maps, crash symbolication, release health, or session replay decide whether a rollout can proceed. Trace and span identifiers in logs support correlation; use a separate tracing system for distributed span-tree investigation.

Flag clients in this design poll. Keep the decision journal in the application rather than treating the flag service as a change-audit ledger, evaluation counter, or dependency manager. Record the prior value before changing it, and retain that evidence outside the flag lifecycle. For requirements involving per-user log deletion, bulk export, or configurable cold retention, verify a suitable storage and governance path before adopting this architecture.

Rollback is a control action. Group resolution is triage. The rehearsal is successful only when both remain explainable after a retry, a worker restart, and a newer rollout.

## Sources

References for the comparison and operating boundaries:

- [Sentry documentation](https://docs.sentry.io/)
- [Rollbar documentation](https://docs.rollbar.com/)
- [GlitchTip documentation](https://glitchtip.com/documentation/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [OpenTelemetry metrics concepts](https://opentelemetry.io/docs/concepts/signals/metrics/)
- [Prometheus instrumentation practices](https://prometheus.io/docs/practices/instrumentation/)

If this operating boundary fits your rollout, start with the [Infrai capability reference](https://docs.infrai.cc/llms.txt) and inspect the documented schemas before building the polling leg.
