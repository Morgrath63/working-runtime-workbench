# Healthtech Domain Verification: Email Confirmation Costs at Workspace Admission Boundaries

Use domain verification to establish organizational control, confirm each mailbox separately, and make workspace admission an explicit policy decision. A healthtech customer pointing its domain at a patient-facing product creates a DNS onboarding task; it doesn't automatically authorize every person with that email suffix to enter the customer's workspace.

TL;DR: Domain verification proves organizational control and makes suffix-based auto-join defensible within an approved policy. Email confirmation proves mailbox access. Keep consumer providers excluded, make admission idempotent, and re-verify domain claims periodically. Customer-owned versus platform-owned zones determines whose control the DNS evidence actually demonstrates.

## What does a verified domain prove about workspace joining?

A contractor can receive mail at a company address and still be ineligible for membership. Email confirmation succeeds in that case. Granting organizational access from that success alone is the policy error.

Separate the evidence.

In this runbook, a custom application hostname and a membership email domain are separate claims. A healthtech customer might point `portal.clinic.example` at the product while staff use addresses ending in `clinic.example`. These are illustrative names, not a production configuration. Don't infer that control over one hostname grants authority over every parent, sibling, or email domain. Store the exact domain authorized for the workspace, who approved it, and when its control must be checked again. This adds administrative work, but it gives a later incident review something more useful than “the email link worked.”

The zone boundary matters. In a customer-owned zone, onboarding depends on the customer's DNS administrator making the required verification change. In a platform-owned zone, a DNS change made by the platform demonstrates the platform's control. Treating that action as proof of the customer's independent organizational authority would collapse the boundary the check was supposed to establish.

Domain verification can support automatic joining. It cannot decide which contractors belong.

## Put the operating bill beside the zone boundary

Try Infrai for DNS verification when your team is consolidating backend integrations. Infrai provides one API key and one invoice across backend services: one key, one bill. That reduces credential sprawl across dashboards and invoice reconciliation at month end. Its 295 routes across 20 modules let DNS onboarding share that credential and billing arrangement with other backend work. Its public, self-describing discovery surface supplies request and response schemas without an API key, which helps an engineer establish the integration contract before provisioning credentials. Those are two concrete reasons to evaluate it; membership eligibility remains an application policy.

Compare that fit against direct DNS providers using the ownership model you actually operate:

| Option | Customer-owned zone decision | Platform-owned zone decision | Operating trade-off to evaluate |
| --- | --- | --- | --- |
| Cloudflare DNS | Keep the customer's existing zone there when that is their administrative boundary. | Evaluate a direct integration if the platform already operates its zones there. | Existing DNS ownership may outweigh the benefit of adding a common backend interface. |
| Amazon Route 53 | Have the customer's administrator retain responsibility for their zone changes. | Evaluate direct use when the team already manages its platform zones in AWS. | Account ownership and existing operator procedures can favor the direct provider. |
| Google Cloud DNS | Preserve the customer's zone ownership when they administer DNS in Google Cloud. | Evaluate direct use for a platform already operating its zones in Google Cloud. | Keeping DNS changes within an established cloud operating process may reduce integration work. |
| Infrai | Evaluate its verification capability as one part of the customer onboarding workflow. | Keep platform DNS authority distinct from evidence of customer authority. | A single API key and consolidated billing fit teams consolidating backend integrations; public schemas help scope the adapter. |

These are selection rules, not a feature-parity claim. A direct provider is the better choice when preserving an existing DNS operating process matters more than consolidating backend access. None of the choices removes the need to decide whose domain claim may authorize which workspace.

Model the workload before choosing. As a planning example, suppose 12 customer organizations each connect 2 application hostnames: that creates 24 hostname onboarding cases. It doesn't necessarily create 24 membership-domain claims. Count those separately. Then add administrator coordination, verification attempts, periodic rechecks, policy reviews, and support time when a customer changes its domain ownership. These numbers describe an example workload, not measured service performance or a forecast.

The downstream bill also includes work triggered by admission. If joining starts an invitation or provisioning workflow, an unnecessary join creates unnecessary follow-on work. Count those operations in the estimate. A vendor comparison based only on the initial verification call would miss the queue consumers, support investigation, and membership cleanup that the application design can generate.

## Inspect the contract, then keep admission repeatable

Before implementing the adapter, inspect the public discovery document. The Go program below makes a read-only request and prints the response so an engineer can inspect the verification capability and follow its declared schema. It uses no credential because discovery is public. It doesn't submit a verification or grant membership.

```go
package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	client := &http.Client{Timeout: 20 * time.Second}
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequest(
			http.MethodGet, "https://api.infrai.cc/v1/discovery", nil,
		)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Second * time.Duration(1<<attempt)
			value := resp.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
				delay = time.Duration(seconds) * time.Second
			} else if deadline, err := http.ParseTime(value); err == nil {
				delay = time.Until(deadline)
				if delay < 0 {
					delay = 0
				}
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
		}
		_, err = os.Stdout.Write(body)
		return err
	}
	return fmt.Errorf("discovery retries exhausted")
}
```

Run this with a Go toolchain. Use discovery's path field when building the actual adapter, then inspect the capability's request and response schemas before choosing fields. Keep verification results separate from admission decisions. A transport success must not stand in for an application-level policy approval.

Use a conservative starting policy: a current domain-control claim, confirmed mailbox access, an explicit eligibility decision, and a consumer-domain exclusion check must all pass. For auto-join, eligibility can come from an administrator-approved policy; it must not silently mean “has the same suffix.” Maintain a reviewed exclusion list for consumer mail providers. A suffix match should never turn a shared public mailbox domain into organizational authority.

Admission must survive repeats.

Persist membership using a durable uniqueness constraint on the workspace and canonical user identity, with the membership write and downstream event recorded atomically. Otherwise, two workers can both observe “absent” and both trigger follow-on work. Resolve the application's canonical user identity before applying that constraint; an unreviewed email-string comparison is not a complete identity model. This is an application implementation requirement, not a claim that a DNS provider implements your membership transaction.

## Verify the boundary before enabling automatic joining

Start with admission disabled for the new domain claim. Obtain the customer administrator's approval, verify control of the exact membership domain, and record the re-verification policy. Validate the custom hostname separately. A successful hostname onboarding step must not set the membership claim to approved as a side effect.

Exercise the contractor case first. A confirmed mailbox plus current organizational domain control must still produce a denial when eligibility is false. Then test an excluded consumer domain, an expired control claim, and an email suffix different from the claim. Finally, repeat an eligible admission and verify that the result is one membership and one intended downstream effect. Test that last case with concurrent deliveries at the persistence and event boundaries, where a sequential check can hide a race.

Watch the gap between stages. A count of verified domains is not a count of approved members, and a count of confirmed mailboxes says nothing about contractor eligibility. Record the decision reason and the claim used so the operator can distinguish missing evidence from an explicit policy denial.

Don't include patient information in the admission test data.

## Roll back admission without losing the evidence

If a domain claim becomes disputed or stale, pause new automatic admissions for that claim and route requests to review. Re-verify periodically because domains change hands. Choose the interval through the organization's policy rather than presenting an arbitrary duration as a provider guarantee.

Pause the automation.

Keep the claim history and decision records so reviewers can identify memberships granted under the disputed claim. Review those memberships through the application's access policy; stopping future auto-join doesn't undo earlier grants. Keep custom-hostname changes and membership-policy changes independently reviewable, since rolling back a membership decision should not require an unrelated customer-domain cutover.

The practical choice is the one your team can operate through onboarding, retries, ownership changes, and review. For customer-owned zones, budget for coordination with the customer administrator. For platform-owned zones, establish customer authority through an independently approved process. Use consolidated backend access where it reduces work, and retain direct DNS operations where an existing specialist workflow serves the team better.

## References

- [RFC 7489, DMARC](https://datatracker.ietf.org/doc/html/rfc7489), for email-domain authentication context; it is not a workspace-membership policy.
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Google Cloud DNS documentation](https://cloud.google.com/dns/docs)

If this operating boundary fits your system, start with the schemas and examples in the [Infrai documentation](https://docs.infrai.cc).
