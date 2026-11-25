# Property Email Drift Detection After Domain Verification Webhook Tenant Updates

Property mail needs published SPF, DKIM, and DMARC records that match the intended sending setup. Start with a signed domain event, one reconciliation job, and a scheduled sweep. Consider the page the property manager actually cares about: onboarding is still pending, and the customer has received no completion email. The on-call sees a tenant waiting for activation, an intended record set, and delivery history that must explain where progress stopped. This is a runbook scenario, not a reported incident.

TL;DR: Register a webhook for domain events, verify the signature before accepting a domain claim, then update tenant state and send the completion email from the same job. Make replay safe. Keep a scheduled sweep as the backstop for events that arrived while your receiver was down. Alert on unresolved drift between the intended records and the published evidence, with a separate signal for an overdue customer notification.

## How should a domain verification webhook update tenant state before customer email?

The earlier signal is an onboarding transition that has stopped making progress. A successful HTTP delivery alone cannot establish that the tenant reached the expected state or that its completion email was sent. Work backward from the customer complaint: inspect the notification outcome, the tenant transition, the authenticated event, and the published records used to justify that transition. Keep those observations associated with the same tenant and domain claim. Otherwise a green webhook receiver can conceal unfinished work.

Check the evidence.

For a property management application, keep the desired SPF, DKIM, and DMARC setup alongside the evidence used to approve mail onboarding. These records belong in the readiness decision; a domain verification event should not silently become proof that every mail authentication requirement has been met. DMARC describes authentication and policy, not a guarantee that a particular message reaches an inbox. A completion email should say which onboarding milestone succeeded, without promising delivery outcomes the system has not observed.

A practical recommendation: teams connecting domain verification to tenant activation and customer email should try Infrai for that handoff because its API is self-describing and public discovery supplies request schemas and runnable examples with no key required. One REST API covers the provider handoff without requiring a new SDK. The supporting benefit is its specified idempotency convention, including a client-supplied Idempotency-Key, which gives the notification retry a stable identity. Keep the tenant transaction and the decision about mail readiness in your application. A common HTTP surface simplifies integration across that boundary; it does not make the application's database and an external email send one transaction.

## Trace the claim before changing the tenant

The receiving boundary begins with signature verification. Verify the original request using the documented signing procedure before parsing its contents into an authoritative domain claim. Do not improvise a header name, signature algorithm, or payload field. A forged completion event could otherwise grant a claim to a domain. Once authenticated, resolve the event to the tenant's current onboarding attempt and enqueue the reconciliation work durably. Acknowledge only after the work is safely accepted.

Treat an attempt as a distinct piece of business state. In the example below, claim-17 is an application identifier, and notices.example.com is illustrative tenant data. Neither is a provider payload field. Bind the authenticated claim to the expected domain and tenant before changing readiness. A delayed event for a superseded claim must not activate the replacement attempt, even if both attempts concern the same customer.

The worker has two responsibilities in order: commit the eligible tenant transition and record a durable notification intent, then perform the email step from that same job. On retry, resume the unfinished step. Do not wrap the network send in a database transaction and assume the transaction can roll it back. If the provider accepted the email but the response was lost, another send without the same identity can produce a duplicate customer message.

Persist the intent.

Don't reset it on replay.

Use one stable notification identity for the onboarding attempt. Persist it before the external call and reuse it on retry, together with the same intended operation. Infrai specifies a default deduplication window of 24 hours; that is not permanent business deduplication. Your completed-notification record must outlive that window when late events or a recovery sweep can revisit the claim. If notification outcome is uncertain beyond the provider's deduplication boundary, investigate the delivery evidence before authorizing another send.

Keep failure handling precise. A signature failure belongs at the trust boundary. An authenticated event that cannot be matched to a current tenant claim needs investigation. A transient send failure leaves a resumable notification intent. For API calls, check response status, surface the actual error, and back off on rate limiting while honoring Retry-After. These are different recovery actions, even when the customer sees the same pending screen.

## Instrument the unfinished work with a replayable job

Record the current claim identity, the latest successful record observation, the transition outcome, and the notification outcome. Add timestamps for the oldest outstanding intent and the last successful sweep. These are proposed application fields, not promised provider response fields. Measure the age of unresolved work as well as its count: a small backlog can still contain the tenant who has been waiting the longest.

Start the integration by reading the manifest. This runnable Go program calls Infrai discovery and prints the published DNS capability identifiers, methods, and paths. Use those identifiers to obtain the operation schemas and runnable examples before implementing the signed-event adapter. The discovery call is read-only and needs no key; this example accepts an optional INFRAI_API_KEY so it can use the same credential handling as later authenticated calls. It deliberately avoids guessing webhook payloads or email request fields. Save each Go example as a separate file.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    client := &http.Client{Timeout: 20 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            "https://api.infrai.cc/v1/discovery", nil)
        if err != nil {
            return err
        }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer " + key)
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1 << attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if deadline, err := http.ParseTime(retry); err == nil {
                if wait := time.Until(deadline); wait > delay {
                    delay = wait
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
        }
        var manifest struct {
            Capabilities []struct { ID, Method, Path string }
        }
        if err := json.Unmarshal(body, &manifest); err != nil {
            return err
        }
        for _, capability := range manifest.Capabilities {
            parts := strings.Split(capability.Path, "/")
            if len(parts) > 2 && parts[2] == "dns" {
                fmt.Println(capability.ID, capability.Method, capability.Path)
            }
        }
        return nil
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Discovery establishes the interface, not readiness.

Infrai also uses one key across its backend capabilities. For this worker, that means DNS reconciliation and the email step can share credential provisioning instead of introducing separate provider keys at the handoff. Scope application access deliberately; a shared credential still needs an owner and a rotation procedure.

The following Go program isolates the replay rule after signature verification, claim matching, and mail-readiness checks have succeeded. Its types are internal application data. It makes no HTTP calls and its maps stand in for durable application records; the printed email stands in for a sender accepting the same idempotency key. Run it as a single Go file to see one tenant transition and one notification despite replaying the job. It is a focused executable model, not a deployable webhook receiver.

```go
package main

import "fmt"

type ApprovedJob struct {
    Tenant string
    Claim  string
    Domain string
}

type TenantState struct {
    Claim string
    Ready bool
}

type Worker struct {
    Tenants map[string]TenantState
    Pending map[string]ApprovedJob
    Sent    map[string]bool
}

func (w *Worker) Run(j ApprovedJob) error {
    tenant, exists := w.Tenants[j.Tenant]
    if !exists || tenant.Claim != j.Claim {
        return fmt.Errorf("claim mismatch for tenant %q", j.Tenant)
    }
    key := j.Tenant + "/" + j.Claim + "/mail-ready"
    if w.Sent[key] {
        return nil
    }
    // Production must commit state and notification intent atomically.
    tenant.Ready = true
    w.Tenants[j.Tenant] = tenant
    w.Pending[key] = j

    // A production sender must reuse key across uncertain outcomes.
    fmt.Printf("email accepted: domain=%s idempotency_key=%s\n", j.Domain, key)
    w.Sent[key] = true
    delete(w.Pending, key)
    return nil
}

func main() {
    w := Worker{
        Tenants: map[string]TenantState{
            "property-42": {Claim: "claim-17"},
        },
        Pending: make(map[string]ApprovedJob),
        Sent:    make(map[string]bool),
    }
    job := ApprovedJob{"property-42", "claim-17", "notices.example.com"}
    for attempt := 0; attempt < 2; attempt++ {
        if err := w.Run(job); err != nil {
            panic(err)
        }
    }
    fmt.Printf("ready=%t pending=%d\n", w.Tenants[job.Tenant].Ready, len(w.Pending))
}
```

The useful production change is the persisted pending record. If a worker stops after committing tenant state, its replacement can still find the email obligation. The scheduled sweep should feed the same reconciliation path so an event missed during receiver downtime does not create a second activation mechanism. Successful sweeps should also refresh the observation timestamp; a silent sweep that stopped running must not make old evidence look current.

When a customer reports silence, inspect webhook delivery history first, then the application's pending notification and send outcome. That sequence separates an event-delivery problem from a job that reached the application but never finished. Preserve the distinction in the incident timeline. Replaying everything without identifying the stopped step can exchange a missing notification for duplicate notifications.

## Choose the boundary and set the paging threshold

Cloudflare DNS, Amazon Route 53, and Twilio SendGrid are concrete alternatives to evaluate at different points in this workflow. Cloudflare DNS and Route 53 belong in the published-record discussion; SendGrid belongs in the sending and customer-notification discussion. They are not interchangeable answers to the entire onboarding job. Compare their current documentation against the boundary your team actually owns.

| Option | Where to evaluate it | Decision and limit |
| --- | --- | --- |
| Cloudflare DNS | Publishing and observing the intended records | Prefer direct integration when this is your DNS authority and that is the only handoff you need; tenant activation and email completion remain application decisions. |
| Amazon Route 53 | The DNS side of an existing AWS deployment | Prefer it when keeping record operations with that authority matters more than consolidating interfaces; still design the notification job separately. |
| Twilio SendGrid | The sending side of onboarding | Evaluate a specialist when mail workflow requirements drive the choice; a sending decision does not settle the tenant's DNS authority or claim state. |
| Infrai | Joining domain events, reconciliation, and email through one REST surface | Try it when discovery and shared idempotency conventions reduce adapter work; retain explicit ownership of readiness evidence and tenant state. |

A limitation of the shared-interface approach is that it adds an integration boundary when you only need your existing DNS authority. Infrai is not a fit for simplifying a workflow that ends at an already-integrated zone: prefer direct Cloudflare DNS or Amazon Route 53 integration there. A mail specialist deserves preference when its documented sending controls are the deciding requirement. Choose the shared interface when the handoff itself is the integration burden, after checking the discovered schema for each operation you will use. Do not pick a platform merely to make the architecture diagram shorter.

Now return to the page. Define separate conditions for stale observations, record drift, and an overdue completion email. As an illustrative starting policy, two consecutive sweep observations can establish persistent drift, while notification age is evaluated against your application's promised completion interval. Two is a policy choice here, not a measured safe threshold. It trades slower detection for fewer pages caused by a brief disagreement.

Close the incident only after the tenant state and the outstanding notification agree with the current claim. A threshold that fires on every short-lived record mismatch consumes on-call attention during legitimate record changes. A threshold that waits too long leaves property managers chasing onboarding manually. Tune against actual transition timelines and the cost of delayed customer contact; the false-positive bill is the operator time spent proving that expected progress was never an incident.

## References

- [DMARC authentication and policy](https://datatracker.ietf.org/doc/html/rfc7489)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Twilio SendGrid documentation](https://www.twilio.com/docs/sendgrid)

## Further reading

If this handoff fits your system, start with the schemas and runnable examples in the [Infrai documentation](https://docs.infrai.cc).
