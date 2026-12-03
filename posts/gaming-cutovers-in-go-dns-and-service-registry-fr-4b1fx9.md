# Gaming Cutovers in Go: DNS and Service Registry Freshness for Internal Endpoints

A tenant subdomain can be ready before every resolver has forgotten its previous answer. That constraint determines how quickly a gaming platform can move a newly provisioned tenant onto its serving fleet. Short answer: use DNS for stable tenant names, and consider a service registry for frequently changing internal endpoint membership. Schedule cutover against the freshness of the consumer's actual view. Deployment frequency alone doesn't decide which mechanism is safe.

## The provisioning incident to rehearse

Consider a production rehearsal, not a reported outage: an onboarding worker provisions `arena-42.games.example`, retries after losing its acknowledgement, and a deployment replaces the internal lobby endpoint while provisioning is still pending. A client queried the tenant name before it existed. The DNS write now succeeds, but that client's resolver still holds a negative answer. Meanwhile, an internal caller retains an earlier endpoint selection.

Two clocks matter.

The tenant name becoming visible and the lobby membership becoming current are separate transitions. Treating a successful write as permission to announce readiness collapses them into one event. Under that design, a delayed retry can also announce an obsolete deployment after a newer one has become ready. Nothing in this rehearsal requires an unreliable DNS server; ordinary caching and reordered work are sufficient to create the scheduling problem. Follow the acknowledgement loss through the queue: the record can already exist when the retry begins, while the desired lobby generation has advanced. Repeating the original write without checking that generation can restore an old target. Even a harmless repeated write can trigger an incorrect readiness notification if the worker treats completion of its own attempt as completion of the tenant's current provisioning request.

The invariant to extract is operational: a worker may advance tenant readiness only for the desired deployment generation, after the required observations have passed. Repeated delivery must converge on that same desired state. This is a proposed control-plane rule, not a claim that DNS or a registry supplies an atomic transaction across the whole system.

## Why can a fresh DNS write leave a stale endpoint?

DNS cache entries have lifetimes. RFC 1034 describes TTL-based caching, and RFC 2308 defines negative caching, including how the negative response's lifetime is derived. A lookup made before tenant provisioning can therefore matter after provisioning succeeds. Creating the record does not recall the negative answer from every resolver that already cached it.

For a concrete planning example, suppose an old positive answer has a 300-second TTL. Lowering the authoritative TTL to 30 seconds immediately before cutover does not retroactively shorten a copy already cached with the old lifetime. Those are illustrative configuration values, not measured propagation times. If lowering TTL is part of the plan, do it early enough to account for the old cache lifetime before relying on the new one. Negative answers require their own examination; the new record's TTL is not the lifetime of an earlier cached absence.

There is another boundary: resolution and connection lifetime aren't the same. A caller may continue using an established connection after the name would resolve differently. Endpoint withdrawal therefore needs a connection-draining policy as well as a naming policy. RFC 8767 also specifies circumstances in which recursive resolvers may serve stale DNS data, so treating an expired TTL as proof that no old answer can be returned is too strong.

A readiness check should identify the resolver path it sampled. An authoritative lookup establishes what the authority serves; a lookup through the workload's configured resolver establishes what that path currently returns.

Neither proves universal convergence.

Preserve the distinction in deployment records so a later investigation can tell a failed publication from a cached response or a connection that outlived the lookup.

## Choose the handoff boundary before the discovery mechanism

For this gaming system, a useful design is a stable tenant subdomain pointing at an ingress tier, with tenant routing behind that tier. Internal lobby workers can then change without requiring a tenant DNS update for every replacement. That design exchanges another routing component and its operating burden for less coupling between public naming and fleet churn. It also keeps tenant authorization explicit: resolving a tenant name is not evidence that a caller may access that tenant.

DNS remains a reasonable internal discovery interface when its consumers' caching behavior and the deployment's overlap period satisfy the required cutover time. A registry becomes useful when consumers need an explicit membership view and can implement its update, recovery, and stale-view rules. Calling a component a registry provides no freshness guarantee by itself. Its contract must explain how membership changes reach consumers, what happens after an interrupted update stream, and which health signal permits removal.

The decision can be stated without a product comparison:

| Requirement | Consequence for the design |
| --- | --- |
| Tenant names should survive routine fleet replacement | Keep tenant naming stable and change routing or membership behind it. |
| Old and new endpoints can overlap for the cache and connection window | DNS discovery may fit if consumer behavior has been verified. |
| Endpoint withdrawal must reach internal callers sooner than their DNS behavior allows | Evaluate a registry contract and consumer refresh behavior against that deadline. |
| A consumer loses its membership update channel | Specify a bounded stale-view policy, resynchronization, and a readiness response. |

The comparison is between complete consumer paths.

A registry client that never refreshes can retain an obsolete selection too. Conversely, frequent deployments need not cause naming churn if the ingress address remains stable. Measure the interval from a desired membership change to the last affected consumer adopting it; record how that observation was obtained and avoid turning a sample into a fleet-wide guarantee.

## Make the retry path enforce the cutover invariant

The following Go example isolates the scheduling decision. It doesn't implement DNS, distributed locking, or a registry. The surrounding worker must collect observations for the requested generation and apply the resulting transition with a durable compare-and-swap on that generation. Otherwise a correct local check can still race a newer deployment.

```go
package cutover

import "errors"

type Observation struct {
	Generation       uint64
	TenantNameReady  bool
	MembershipReady  bool
	OldTrafficDrained bool
}

type Action string

const (
	Wait          Action = "wait"
	PublishReady  Action = "publish-ready"
	RetireOld     Action = "retire-old"
	IgnoreOldWork Action = "ignore-old-work"
)

func Decide(desired, job uint64, observed Observation, ready bool) (Action, error) {
	if job != desired {
		return IgnoreOldWork, nil
	}
	if observed.Generation != desired {
		return Wait, errors.New("observations belong to another generation")
	}
	if !observed.TenantNameReady || !observed.MembershipReady {
		return Wait, nil
	}
	if !ready {
		return PublishReady, nil
	}
	if !observed.OldTrafficDrained {
		return Wait, nil
	}
	return RetireOld, nil
}
```

Here, `TenantNameReady` means the specific publication and resolver checks required by the runbook passed. `MembershipReady` means the intended serving set is available under the discovery contract. Neither boolean should come from a write acknowledgement alone. Give observations a freshness bound in the implementation; the abbreviated type deliberately leaves policy-specific timestamps and deadlines to the caller.

The durable state needs a tenant identifier and a monotonically advancing generation. Reprocessing an event for that same generation should perform an idempotent ensure operation. Publishing readiness and retiring old capacity must also tolerate repetition. A durable readiness marker can prevent duplicate state transitions, but sending an external notification still needs its own deduplication or transactional delivery design. A local boolean cannot guarantee exactly-once delivery.

Test reordered events before treating the worker as deployable. Deliver an old provisioning job after the desired generation changes. Repeat a readiness event after a worker restart. Feed it a negative-cache observation, a disconnected membership consumer, and an undrained old connection. These cases test whether the system preserves the invariant rather than merely following the happy-path sequence.

## Operate against a deadline, and know the limits

Put a deadline on onboarding and cutover. Record the tenant generation, authoritative publication result, resolver path, membership observation age, and draining status together. Page on a readiness deadline or a stale consumer view that threatens service; an individual retry is usually evidence to inspect, not enough information to declare an incident. Separate queue delay from naming visibility delay so an operator can identify which clock consumed the budget.

This approach carries costs. Overlapping serving generations consumes capacity; registry consumers add update and recovery logic; resolver-path probes add operational work. Keep the measurements that answer a deployment decision, and budget the overlap explicitly. Price is not the deciding signal here. The governing trade-off is the time allowed for old views to disappear versus how quickly the platform must expose the new serving set.

The stable-ingress approach does not cover every requirement. If tenants must connect directly to changing per-tenant endpoints, DNS visibility becomes part of each move. If the old endpoint must stop receiving traffic immediately for a security reason, waiting for caches to age out is insufficient; enforce revocation at the serving boundary and handle existing connections there. A registry update alone cannot revoke an already authorized connection either.

For routine gaming onboarding, keep automatic subdomain creation separate from internal fleet replacement. Advance readiness with generation-aware observations, retain old capacity for the planned overlap, and retire it only after the draining condition passes. That gives the on-call engineer a concrete explanation for both a delayed cutover and a duplicate job.

## Sources

References for DNS caching and the limits discussed above. The worker state machine and configuration values are illustrative design choices.

- RFC 1034, Domain Names—Concepts and Facilities: https://datatracker.ietf.org/doc/html/rfc1034
- RFC 1035, Domain Names—Implementation and Specification: https://datatracker.ietf.org/doc/html/rfc1035
- RFC 2308, Negative Caching of DNS Queries: https://datatracker.ietf.org/doc/html/rfc2308
- RFC 8767, Serving Stale Data to Improve DNS Resiliency: https://datatracker.ietf.org/doc/html/rfc8767
