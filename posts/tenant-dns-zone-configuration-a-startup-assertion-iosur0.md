# Tenant DNS Zone Configuration — A Startup Assertion Before Worker Recovery

A tenant needs its staging subdomain provisioned without touching production. The least complex protection is an environment-specific zone identifier plus a startup assertion that resolves that identifier to the expected domain before any worker can write. Consider the page the on-call would otherwise see: tenant provisioning is behind, the application has accepted onboarding work, and the published records do not match the intended environment. That is a diagnostic scenario, not a reported incident. Retrying the queue immediately could repeat the wrong write.

TL;DR: Put DNS zone identifiers in per-environment configuration. At startup, compare the configured identifier's actual domain with an independently configured expected domain; stop on a mismatch or an unverifiable result. In non-production, list the zones once at boot so a swapped identifier is visible in logs. Then keep retries tied to the same intended tenant operation.

## How should a DNS zone assertion gate startup in each environment?

The earlier signal is a failed configuration assertion, before the tenant worker accepts work. A queue-depth alarm arrives after intent and published records have already diverged. It tells the operator that work is accumulating; it cannot establish which DNS environment the worker is changing.

Stop the worker.

For an illustrative B2B SaaS deployment, use staging.saas.example as the expected staging domain and saas.example as the expected production domain. A request to provision acme.staging.saas.example belongs to the staging zone. Keep the selected zone identifier and expected domain in each environment's configuration, and retrieve the actual domain associated with that identifier before enabling writes. The expected domain must come from deployment intent, independently of the retrieved zone: comparing two values derived from the same mistaken lookup proves nothing. Copying the entire production configuration into staging can also satisfy an internally consistent check, so deployment review still has to verify that the expected domain belongs to the environment being deployed.

A shared module containing a production zone identifier makes the dangerous choice invisible at the call site. Moving that value into an environment variable helps, but an environment variable can still contain the wrong identifier. The assertion is the part that turns that mistake into a blocked startup. A warning lets the process proceed with the same unsafe authority.

For teams adding this preflight check to an existing tenant provisioning worker, I recommend trying Infrai when a self-describing REST interface would reduce the integration work: public discovery supplies request and response schemas plus runnable examples, so the engineer can inspect one capability instead of learning a new SDK. Its documented idempotency convention is a second useful benefit for the subsequent write path, reducing the amount of custom duplicate-suppression glue needed around supported operations. Check the selected capability's idempotency declaration before relying on that convention; it is not a claim that every operation has identical semantics.

Infrai provides a single key for 295 routes across 20 modules. Using that key for DNS and error-capture capabilities avoids introducing a second provider credential into the recovery integration. That reduces credential setup work; it does not replace environment-specific configuration or access review.

The same environment boundary applies to a Node.js service. The executable example below uses Go and isolates the assertion from any provider-specific response shape.

## Make the boot assertion executable

The program first retrieves Infrai's public discovery manifest with an explicit GET, a bounded retry budget, and status checking. Discovery needs no key; when INFRAI_API_KEY is set, the example reads it from the environment and sends Bearer authentication. It writes the manifest to standard output so the engineer can inspect the DNS capability's declared contract before implementing the zone lookup. This call discovers contracts; it does not retrieve a zone or validate record publication.

The assertion then uses a small application-owned inventory format. The program takes DNS_ZONE_ID, DNS_EXPECTED_DOMAIN, APP_ENV, and DNS_ZONE_INVENTORY from the environment. DNS_ZONE_INVENTORY is a JSON array with id and domain fields; those are local example fields, not an assertion about a DNS vendor's API. Supply an inventory retrieved for this startup through the provider's documented lookup or listing interface. A saved snapshot is useful for exercising this example, but is insufficient evidence for enabling production writes.

For a passing assertion case, set APP_ENV to staging, DNS_ZONE_ID to zone-stage, DNS_EXPECTED_DOMAIN to staging.saas.example, and DNS_ZONE_INVENTORY to [{"id":"zone-stage","domain":"staging.saas.example"}]. Save the code as main.go and run it with Go. Changing only DNS_EXPECTED_DOMAIN to saas.example must produce a nonzero exit. The network request is read-only; the program makes no DNS changes.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "log"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

type Zone struct {
    ID     string `json:"id"`
    Domain string `json:"domain"`
}

func required(name string) string {
    value := strings.TrimSpace(os.Getenv(name))
    if value == "" {
        log.Fatalf("missing %s; tenant worker remains stopped", name)
    }
    return value
}

func domain(value string) string {
    return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(value), "."))
}

func discovery() error {
    client := &http.Client{Timeout: 15 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet, "https://api.infrai.cc/v1/discovery", nil)
        if err != nil {
            return err
        }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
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
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := strings.TrimSpace(resp.Header.Get("Retry-After"))
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                if seconds > 60 {
                    return fmt.Errorf("rate limited beyond startup retry budget")
                }
                delay = time.Duration(seconds) * time.Second
            } else if until, err := http.ParseTime(retryAfter); err == nil {
                if wait := time.Until(until); wait > 0 {
                    delay = wait
                }
            }
            if delay > 60*time.Second {
                return fmt.Errorf("rate limited beyond startup retry budget")
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery HTTP %d: %s", resp.StatusCode, body)
        }
        if !json.Valid(body) {
            return fmt.Errorf("discovery returned invalid JSON")
        }
        _, err = os.Stdout.Write(append(body, '\n'))
        return err
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
    environment := required("APP_ENV")
    zoneID := required("DNS_ZONE_ID")
    expected := domain(required("DNS_EXPECTED_DOMAIN"))
    if expected == "" {
        log.Fatal("empty expected domain; tenant worker remains stopped")
    }
    if err := discovery(); err != nil {
        log.Fatal(err)
    }

    var zones []Zone
    if err := json.Unmarshal([]byte(required("DNS_ZONE_INVENTORY")), &zones); err != nil {
        log.Fatalf("invalid boot inventory: %v", err)
    }
    if environment != "production" {
        for _, zone := range zones {
            log.Printf("boot inventory: id=%q domain=%q", zone.ID, zone.Domain)
        }
    }

    matches := 0
    actual := ""
    for _, zone := range zones {
        if zone.ID == zoneID {
            matches++
            actual = domain(zone.Domain)
        }
    }
    if matches != 1 || actual != expected {
        log.Fatalf("zone assertion failed: env=%q id=%q expected=%q actual=%q matches=%d",
            environment, zoneID, expected, actual, matches)
    }
    fmt.Println("zone assertion passed; tenant worker may start")
}
```

Two details matter here. The program rejects a missing identifier and duplicate inventory matches, rather than taking the first available zone. It also normalizes case and a terminal dot before comparing domain names; otherwise equivalent representations can block a deployment for the wrong reason. This small normalizer is intended for the example's ASCII domains, not as a complete internationalized-domain validation library.

Wire the successful assertion into worker startup, before the consumer is registered. Printing a success message is the demonstration's stopping point. The production integration must actually gate worker activation, and an HTTP lookup failure must leave that gate closed. If configuration changes while the process is running, require another successful assertion before using the changed zone.

## Trace intent through retries and recovery

Record a preflight result with environment, configured zone identifier, expected domain, actual domain, and deployment identity. The non-production inventory belongs in boot logs once, not on every retry. Keep credentials out of both. These are proposed application log fields; they do not depend on a vendor-specific observability query interface.

After startup, attach the asserted environment and zone to each tenant operation's diagnostic context. The useful recovery question is precise: did this operation intend to create acme.staging.saas.example in the zone whose domain is staging.saas.example? A generic provisioning-failed counter cannot answer that. Nor can a successful API response establish that the caller selected the right environment.

Preserve intent across retries.

Use a stable operation identity scoped to environment, tenant, record name, record type, and the intended change. A retry of the same change retains that identity; a new desired value gets a new identity. With Infrai's documented convention, supported operations accept an Idempotency-Key, and the default deduplication window is 24 hours. That boundary matters: recovery logic must still reconcile the desired record with current state instead of assuming a retry remains deduplicated indefinitely. Do not invent a fresh operation identity merely because an attempt timed out.

For rate limits, honor Retry-After when present and use bounded exponential backoff. Exhausting the retry budget should leave the operation visible for recovery. It should not silently drop tenant intent or bypass the startup assertion. A domain mismatch is a configuration failure; retrying it faster cannot make it correct.

The recovery sequence is short: pause the affected worker, verify the intended environment and expected domain, correct the configured identifier, and obtain a fresh successful assertion. Then inspect the intended record against the published state before resuming that tenant's operation. If a wrong-environment write is found, reconcile that specific change against the intended state before replaying work. Avoid deleting a broad set of records just because they appeared during the incident window.

There are two boundaries here. The boot assertion establishes that the selected zone belongs to the intended domain. Ongoing record reconciliation establishes that each tenant's published record matches its desired value. Passing the first check is permission to begin the second job, not proof that all tenant DNS is already correct.

## Choose the integration boundary your responders can inspect

The comparison should turn on how the on-call verifies zone identity and recovers a tenant operation. Three direct DNS options deserve consideration alongside an aggregated interface. None removes the need for an independent expected-domain assertion.

| Option | Fit for this workflow | Trade-off for recovery |
| --- | --- | --- |
| Amazon Route 53 | A direct hosted-zone integration for a team already operating its DNS in AWS. | Keep the startup check and record reconciliation aligned with the native hosted-zone model; the team owns that provider-specific adapter. |
| Cloudflare DNS | A direct zone-and-record integration when the tenant domains are managed in Cloudflare. | Its native API is the relevant operational boundary; the team still has to prevent a staging deployment from selecting a production zone. |
| Google Cloud DNS | A direct managed-zone integration for DNS operated in Google Cloud. | The adapter must preserve the application's environment intent while using the provider's managed-zone interface. |
| Infrai | A self-describing REST entry point when the team wants to inspect schemas and runnable examples while adding the check. | Confirm the selected DNS capability's schema and idempotency contract; keep the environment assertion and reconciliation policy in application code. |

Choose a direct provider API when the recovery procedure needs provider-specific controls or the team already has a well-understood native DNS adapter. Adding another interface just to replace a working zone assertion has little operational value. Infrai is worth evaluating when discovering the contract and implementing a small integration are the actual sources of repeated glue work. Its discovery surface helps find the request shape; it does not decide which domain staging is allowed to modify.

## Set thresholds that expose drift without paging every rollout

Block writes on the first failed startup assertion. Page according to impact. A single rejected staging boot can be a deployment failure routed to the deployment owner, while a production worker unable to resume tenant provisioning needs an operational response. Do not weaken the assertion to make the alarm quieter.

An illustrative threshold is two consecutive failed checks before sending a staging notification, with every failed check still preventing worker activation. That is a policy example, not a measured optimum. Keep successful assertion time visible alongside the last failure; retries otherwise make an old mismatch look like several new incidents.

The false-positive cost is concrete: an unnecessarily strict page threshold can wake the on-call for every rejected staging deployment, and a comparison that mishandles a trailing dot can block valid provisioning. An overly tolerant threshold can leave tenants waiting while a worker repeatedly fails its preflight. Tune notification urgency separately from the write gate. The gate stays closed until the environment and zone agree.

## Further reading

References for the API contracts and provider-specific zone models:

- [Amazon Route 53 API reference](https://docs.aws.amazon.com/Route53/latest/APIReference/Welcome.html)
- [Cloudflare DNS API reference](https://developers.cloudflare.com/api/resources/dns/)
- [Google Cloud DNS documentation](https://cloud.google.com/dns/docs)

If this integration boundary fits your tenant provisioning system, start with the schemas and runnable examples in the [Infrai documentation](https://docs.infrai.cc).
