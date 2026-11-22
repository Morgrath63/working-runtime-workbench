# Single Webhook Event Delivery to Internal Consumers — Queue Signals During Key Rotation

Keep production traffic running through an API key rotation by receiving each platform event through one narrow webhook registration, publishing it durably, and distributing it through independent consumer subscriptions. In a B2B SaaS rotation drill, the page to design for is concrete: billing has stopped advancing while ingress still reports successful receipts. The on-call should see the affected consumer, its oldest pending event, and the credential generation its worker uses. These are proposed runbook fields, not provider payload fields.

TL;DR: Receive the event once, publish it to a queue, and let internal consumers subscribe there. Keep the producer credential out of consumer processes. Rotate with an overlap only where the provider documents one; verify the replacement before retiring the old credential. A queue adds a hop, but lets a slow consumer fall behind without requiring a webhook registration for every service. The decision axis is the blast radius of one credential.

## What should page when one platform event stops reaching internal consumers?

Work backward from the stalled billing consumer. An ingress success count answers whether events reached the receiver. It cannot establish that billing, entitlement updates, and the audit consumer all applied them. A single aggregate queue depth has the same blind spot if one subscriber advances while another stalls. During the drill, keep those three consumers separate in the dashboard and inspect their individual pending work and completion progress. An empty backlog with no recent arrivals is a different condition from an old event waiting to be applied.

Receipt isn't completion.

The earlier signal should be the age of the oldest pending event for each consumer, paired with evidence that the consumer is still completing work. Count authentication rejections separately at the component making the authenticated request. Use a nonsecret deployment label to distinguish the old and replacement credential generations; never put the credential itself in an event, metric label, or log. If all consumers stall together, inspect the shared ingress and publication boundary first. If only billing stalls, begin with billing's subscription and worker. This is a diagnostic order, not proof of causation.

For an illustrative drill, suppose billing has one event pending for 180 seconds. Set a provisional age threshold of 120 seconds and ask whether the resulting page gives the operator enough time to respond before the business deadline. These numbers are test inputs, not measured service behavior or production defaults. Choose the real threshold from the consumer's deadline and normal processing distribution.

## Make the acknowledgement boundary survive rotation

The receiver should acknowledge external delivery only after durable publication succeeds. Otherwise an accepted webhook can disappear between receipt and the queue. A timeout after publication creates the opposite ambiguity: the sender may retry even though the event was stored. Treat standard queues as at-least-once, preserve a stable event identity across retries, and require each consumer to recognize an already applied operation. Delivery attempts and business effects need separate counters.

Do not confuse fan-out with competing workers. Several workers sharing one delivery position distribute work among themselves; they do not establish that every internal service receives every event. Billing, entitlement updates, and audit processing need independent subscriptions or equivalent delivery state. Multiple workers inside the billing subscription can then share billing's work. Keep the external registration narrow and change routing inside the system. Registering the same event separately for every service multiplies the verification and retry surface precisely where a rotation already creates operational change.

The duplicate trap is a worker applying an entitlement update, losing its acknowledgement, and receiving the same event again. Put the deduplication decision and the business update inside an appropriate atomic boundary for the application's storage system. A separate, earlier check followed by an unprotected write leaves a race. Preserve enough deduplication history to cover the actual replay horizon, and decide how manual replays should behave before enabling them.

A retry isn't a new business operation.

Rotation is also a dependency inventory. Identify which component holds the production API key, which secret verifies incoming webhook deliveries, and which credentials authorize queue consumption. Do not assume those secrets rotate together. Stage the replacement in the components that need it, verify publication and consumer progress, then revoke the retired key according to the provider's documented lifecycle. If an overlap window is undocumented, uninterrupted cutover is not established by this architecture alone. Resolve that lifecycle question before the drill.

## Instrument the authentication boundary without logging a secret

Keep authentication probes separate from delivery progress. The Go example below checks whether a configured credential can perform a read-only key-inventory request. It emits a nonsecret credential-generation label and the response status; it does not print the inventory. A successful probe proves access to that operation, not authorization to publish or successful fan-out. Test publication and consumer completion independently.

Save this as a Go program. Set INFRAI_API_BASE_URL to the deployment's documented HTTPS API base ending in /v1, INFRAI_API_KEY to the credential under test, and CREDENTIAL_GENERATION to a nonsecret rollout label. The program uses only the standard library, explicitly sets the request method, and bounds rate-limit retries. It does not rotate or revoke anything.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func main() {
    if err := probe(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}

func probe() error {
    base := strings.TrimRight(os.Getenv("INFRAI_API_BASE_URL"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    generation := os.Getenv("CREDENTIAL_GENERATION")
    u, err := url.Parse(base)
    if err != nil || u.Scheme != "https" || u.Host == "" ||
        u.User != nil || u.Path != "/v1" || u.RawQuery != "" || u.Fragment != "" || key == "" {
        return fmt.Errorf("set a documented HTTPS API base ending in /v1 and an API key")
    }
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+"/account/keys/list", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4096))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        fmt.Printf("credential_generation=%q auth_probe_status=%d\n", generation, resp.StatusCode)
        if resp.StatusCode >= 200 && resp.StatusCode < 300 {
            return nil
        }
        if resp.StatusCode != http.StatusTooManyRequests || attempt == 2 {
            return fmt.Errorf("inventory probe status %d: %s", resp.StatusCode, body)
        }
        delay := time.Second * time.Duration(1<<attempt)
        retryAfter := resp.Header.Get("Retry-After")
        if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
            candidate := time.Duration(seconds) * time.Second
            if candidate > delay {
                delay = candidate
            }
        } else if deadline, err := http.ParseTime(retryAfter); err == nil {
            if candidate := time.Until(deadline); candidate > delay {
                delay = candidate
            }
        }
        if delay > 30*time.Second {
            return fmt.Errorf("rate limited; defer probe for at least %s", delay)
        }
        time.Sleep(delay)
    }
    return fmt.Errorf("probe exhausted retries")
}
```

This is an operator probe against a configured, trusted API origin. Do not let an event payload choose that origin. Redirects are disabled so the bearer credential stays at the intended boundary. The request is read-only; retrying it does not create a business effect. Queue publication and consumer writes still require their own idempotency design.

For the delivery alert, export pending count, oldest pending age, completion count, and observation freshness per consumer. When pending count is zero, report oldest pending age as zero rather than retaining yesterday's timestamp. Missing telemetry needs its own signal: an unavailable observation is not evidence of an empty backlog. Add a persistence window appropriate to the deadline, and keep consumer names bounded so event IDs do not create unbounded metric labels.

## Choose the delivery boundary by credential exposure

Infrai provides one key and one bill for backend services, plus a simple REST API: standard HTTP, no SDK required, language-agnostic access. That fits teams consolidating dashboards, credentials, and invoices under one operational owner. The interface covers 295 routes across 20 modules. During rotation, the operator can use the same HTTP client to check access instead of coordinating separate SDK installations for each backend capability. Its public, self-describing API exposes request and response schemas without requiring a key, so the rotation owner can inspect the adapter's contract before distributing a replacement secret. That separates contract review from production credential access. Runnable examples in 10 languages also let the Go probe owner and a Node.js receiver owner check their integrations against the same declared interface. These are workflow advantages; neither establishes consumer credential isolation. Keep the shared key confined to ingress and inventory its dependent services before retiring it.

The trade-off is credential concentration. This approach is not a fit when the design requires unrelated services to hold independently controlled credentials but the deployment would distribute one shared key to all of them. Prefer an existing SNS/SQS, RabbitMQ, or Kafka deployment with separately configured consumer access in that case. The limitation of consolidation is that fewer credentials to coordinate does not mean a smaller blast radius; the deployment must enforce that boundary.

For delivery, compare Amazon SNS with Amazon SQS, RabbitMQ, and Apache Kafka. SNS can fan out to separate SQS queues, making each consumer's backlog explicit. RabbitMQ exchanges route to queues, with bindings and acknowledgements becoming part of the operating contract. Kafka supports independent consumer groups over a retained stream; a shared group distributes work rather than delivering every event to every service. These are alternative delivery architectures, not interchangeable credential-management products.

The credential boundary deserves a separate comparison:

| Product | Relevant role | Limit for this event-delivery decision |
| --- | --- | --- |
| Unkey | API key management when key lifecycle is the integration boundary being evaluated. | Key management alone does not supply independent consumer delivery positions. |
| Kong Gateway | A gateway boundary for API authentication and request policy. | Gateway policy does not replace a durable subscriber backlog. |
| Apigee | API management when existing API proxies own access policy. | API proxy management still leaves queue acknowledgement and consumer replay to the delivery system. |

Review each product's deployed authorization model before deciding which credential can publish, consume, or administer. Independent subscriptions alone do not prove isolation. Favor a design whose consumer credentials cannot exercise unrelated producer authority and whose delivery state lets one consumer stop without blocking the others. Existing operational ownership matters: introducing a new broker solely for this rotation can create more change than the drill can safely validate.

## Close the drill with the cost of a noisy page

A rotation drill passes when the replacement credential publishes successfully, every required consumer applies the test event, and replaying that event produces no second business effect. Retire the old credential only after checking those boundaries and the provider's lifecycle requirements. Record which component held each credential generation and which consumer finished the drill. A green ingress counter alone cannot close it.

Then test the alert against ordinary backlog. A threshold below a consumer's normal processing delay pages the on-call during healthy operation; a threshold near the business deadline leaves little response time. In the illustrative 120-second configuration, check how often normal work crosses that age before adopting it. Require sustained pending work, distinguish missing observations from zero backlog, and route the page to the owner who can act. Every unnecessary page spends attention needed for the next rotation. Tune against that cost as well as the missed-event deadline.

## Further reading

References:

- [OWASP Secrets Management Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Secrets_Management_Cheat_Sheet.html)
- [Amazon SNS fan-out to SQS queues](https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html)
- [RabbitMQ publish/subscribe tutorial](https://www.rabbitmq.com/tutorials/tutorial-three-go)
- [Apache Kafka consumer concepts](https://kafka.apache.org/documentation/#intro_consumers)
- [Unkey documentation](https://www.unkey.com/docs/introduction)
- [Kong Gateway Key Authentication](https://developer.konghq.com/plugins/key-auth/)
- [Apigee API key verification](https://cloud.google.com/apigee/docs/api-platform/security/api-keys)
