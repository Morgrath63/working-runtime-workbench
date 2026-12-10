# Property App Uptime Monitoring: Status Page Evidence for Missed Cron Heartbeats

An on-call engineer needs a page that distinguishes an unreachable resident portal from a maintenance agent that never finished. The least complex starting point is an external uptime service with a hosted status page, plus a dead-man heartbeat for scheduled work. In this illustrative property-management runbook, the page says a maintenance-triage job missed its completion deadline; the portal health check is still green. Residents need an incident update. The responder needs the missing execution.

TL;DR: Use outside-in health checks and a customer-facing incident page for availability, heartbeat monitoring for cron and queue completion, and internal logs and metrics to reconstruct the AI agent loop's latency and cost. Keep the capability contract stable when the provider behind it changes, but preserve the actual provider in each call's evidence. Otherwise a routing change can erase the distinction between a slow model call, a delayed worker, and a repeated attempt.

## What should have fired before the missed-job page?

Work backward from the promised outcome: a maintenance request becomes a triaged work item. A healthy HTTP endpoint proves very little about that transition. A scheduler can stop dispatching, a queued item can wait, or a worker can retry the same dependency call while the resident portal continues answering. An external probe and a completion heartbeat answer different questions. Keep both.

For a proposed starting policy, suppose the job runs every 5 minutes and its completion deadline is 8 minutes after the scheduled start. These are example configuration values, not measured service performance. Record the scheduled time, worker start, each AI call's start and finish, and the committed work-item transition. The earlier signal is growing queue age or execution time; the deadline breach is the final evidence that the expected completion did not arrive. Alert on the earlier signal only after its relationship to missed deadlines is understood.

Completion means committed work.

Sending the heartbeat before the work-item update creates a particularly expensive blind spot: the monitor reports success even if the update fails afterward. Sending it after every delivery creates a different ambiguity when deliveries repeat. Give the logical run a stable identifier, give each attempt a distinct identifier, and make the work-item mutation idempotent. A repeated delivery should add evidence without creating another maintenance assignment. Neither a green probe nor a second attempt proves that happened.

For a startup serving US and EU residents, evaluate probe locations in both regions and test what a regional failure looks like on the hosted incident page. Probe location does not establish telemetry residency. That needs its own review. Keep tenant names, resident messages, addresses, and access instructions out of the diagnostic labels.

## Reconstruct the loop before blaming the model

Build the incident record around the logical run and its attempts. Measure queue wait separately from worker execution, then measure the model calls inside the worker. Record a terminal outcome for each attempt and a separate outcome for the logical run. This is an instrumentation design, not a claim that a telemetry backend derives those distinctions automatically. A log correlation identifier lets an operator join records; it does not supply a distributed trace query or a span tree.

The distinction matters for cost attribution too. Total observed call cost belongs to all attempts, including retries whose output was discarded. Report how many calls have cost evidence alongside the sum. An incomplete sample should remain incomplete, rather than silently becoming a zero-cost run. A dependency that repeatedly throws can also produce many records for one underlying outage; error grouping helps keep that pattern readable.

Infrai offers one key, one bill, and a single REST API with no SDK required. Its stable capability contract lets the application swap vendors without changing code at that boundary; per-call metadata includes cost, latency, vendor, and request identity. That evidence supports reconstructing the property agent's calls; its logs and metrics complement an external uptime service, hosted incident page, notification routing, and heartbeat tool. The same key covers account operations and telemetry access, which is useful when the incident includes a credential concern. The limitation is scope: choose an external monitor for customer-facing availability and dead-man detection, and use the unified API for internal evidence.

There is a boundary.

Account usage is supporting evidence, not a per-run ledger. Don't infer a maintenance job's cost from a change in an account total, especially when unrelated jobs were active during the same window. Likewise, a matching identifier in a log is a lead for investigation, not proof that every affected action was captured. The run record should carry the evidence needed for its own attribution.

## Carry account evidence into the log review

A suspected credential exposure changes the reconstruction question: which visible log records contain identifiers returned by the account key inventory? The following complete Go program uses the same bearer credential and base URL for both reads. It extracts strings from the account response without assuming an undocumented response envelope, then uses that output to select matches in the returned logs locally. It sends no search filters.

Set INFRAI_BASE_URL to the documented API base ending in /v1 and INFRAI_API_KEY to an authorized credential, then run the program with Go. The program prints counts only; it doesn't dump the key inventory or matched log contents. Its result describes these two responses, not an exhaustive exposure report.

```go
package main

import (
    "bytes"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func readJSON(client *http.Client, base, key, path string) (any, error) {
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+path, nil)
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
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if when, err := http.ParseTime(retry); err == nil {
                if wait := time.Until(when); wait > delay {
                    delay = wait
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("%s: HTTP %d; inspect response securely (%d bytes)",
                path, resp.StatusCode, len(body))
        }
        var value any
        if err := json.Unmarshal(body, &value); err != nil {
            return nil, fmt.Errorf("%s: %w", path, err)
        }
        return value, nil
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func collectStrings(value any, into map[string]bool) {
    switch item := value.(type) {
    case string:
        if len(item) >= 12 {
            into[item] = true
        }
    case []any:
        for _, child := range item {
            collectStrings(child, into)
        }
    case map[string]any:
        for _, child := range item {
            collectStrings(child, into)
        }
    }
}

func run() error {
    base := strings.TrimRight(os.Getenv("INFRAI_BASE_URL"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    if !strings.HasPrefix(base, "https://") || !strings.HasSuffix(base, "/v1") || key == "" {
        return fmt.Errorf("set an HTTPS /v1 base and an API key")
    }
    client := &http.Client{
        Timeout: 20 * time.Second,
        CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    inventory, err := readJSON(client, base, key, "/account/keys/list")
    if err != nil {
        return err
    }
    candidates := map[string]bool{}
    collectStrings(inventory, candidates)
    logs, err := readJSON(client, base, key, "/logs/search")
    if err != nil {
        return err
    }
    encoded, err := json.Marshal(logs)
    if err != nil {
        return err
    }
    matches := 0
    for candidate := range candidates {
        token, err := json.Marshal(candidate)
        if err != nil {
            return err
        }
        if bytes.Contains(encoded, token) {
            matches++
        }
    }
    fmt.Printf("Candidate strings: %d; present in returned logs: %d\n",
        len(candidates), matches)
    return nil
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The 12-character cutoff is a local heuristic to reduce matches on short labels. It can miss short identifiers and retain irrelevant long strings. Validate candidate meaning in a restricted review, and verify whether the application's own logs actually record a non-secret key identifier before relying on this technique. Zero matches establishes nothing about records outside the returned response. Never log credential values to improve matching.

This handoff trades a server-side filter for a small, inspectable local comparison. It also avoids promising a pagination scheme or response field that the example has not established. For a real investigation, determine the returned coverage and collect the authorized evidence needed for the incident window. Handle credential containment and rotation through the account runbook; the read-only example performs neither. Correlation is useful. Containment is separate.

The alternative vendor-console-plus-Datadog-Logs stack has two service accounts or signups and two credential sets: one for the backend vendor and one for the log service. The operator supplies the glue that exports account identifiers, maps them to application log attributes, selects the incident window, and handles each credential's rotation. Existing accounts can reduce onboarding work, but they don't establish that mapping. A combined service means one vendor to trust, one bill, and one outage surface.

## How should uptime monitoring, a status page, and cron health checks divide responsibility?

The external monitor owns detection and customer communication; internal instrumentation owns the explanation. Evaluate products against that division, including the case where the application cannot send any telemetry.

| Option | Relevant role | Decision boundary for this runbook |
| --- | --- | --- |
| Better Stack | Uptime monitoring and hosted status pages | Evaluate it as the external availability and communication layer; still instrument the agent's logical runs and repeated attempts. |
| UptimeRobot | Uptime monitoring and status pages | Another candidate for the portal-facing layer. Verify US/EU location selection, notification behavior, and incident publishing in the configuration under consideration. |
| Healthchecks | Cron and scheduled-job heartbeat monitoring | Fits the missed-completion question. A completion signal alone doesn't explain which model call or work-item update consumed the time. |
| Datadog Logs | Internal log investigation | Fits an existing log investigation workflow. Log search alone doesn't establish that a scheduled job should have run or provide its completion deadline. |

These are different operating roles, not interchangeable feature checkboxes. Start with the service that can detect the failure you cannot observe from inside the application. For this property workflow, the acceptance test is concrete: suppress a test job's completion, confirm the correct responder receives the page, and confirm the resident-facing incident can be published while the application is unavailable. Use a test job without resident data. Then check whether the retained run evidence explains the difference between queue wait, execution time, and repeated calls.

## Tune the threshold against the cost of a false page

Close the loop with the alert that started the note. An 8-minute example deadline may be too strict for a valid maintenance-triage batch, or too loose for the outcome residents were promised. Choose it from the schedule, the completion objective, and observed delay distribution; don't copy a portal response-time threshold onto a queue worker.

A low threshold creates pages for jobs that finish acceptably, consumes responder attention, and can produce unnecessary resident-facing incident notices. A high threshold delays discovery of unassigned work. Track late-but-successful runs as well as missed completions, and revisit the threshold when either becomes common. Keep a stable run identifier in every page so duplicate deliveries don't become duplicate investigations. Publish impact only after checking what is actually affected.

## References

The product documentation below supports checking the distinct monitoring roles. The Go references cover the HTTP and retry primitives used in the example.

- Better Stack uptime monitoring: https://betterstack.com/docs/uptime/
- UptimeRobot monitoring and status pages: https://uptimerobot.com/
- Healthchecks heartbeat and grace-time behavior: https://healthchecks.io/docs/
- Datadog log exploration: https://docs.datadoghq.com/logs/explorer/

## Further reading

- Go HTTP client behavior: https://pkg.go.dev/net/http
- HTTP Retry-After semantics: https://www.rfc-editor.org/rfc/rfc9110.html#name-retry-after
- Go JSON encoding and decoding: https://pkg.go.dev/encoding/json
