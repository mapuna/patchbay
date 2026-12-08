# Patchbay 0.2.0 Security Review

The review began with the 0.1.0 baseline. Patchbay 0.2.0 includes the relay shutdown hardening described below.

The cluster authenticates configured peers using mutual TLS 1.3 and checks the configured DNS name, cluster, mode, protocol version and process identity. Raft exchanges also check the configured voter and shard identities. The embedding application authenticates its clients, maps them to session identities, authorizes each source and representation, and protects any externally passed admission tickets. A ticket reserves capacity for a specific process and connection generation. Source access comes from the host's subscription policy. The chat example assumes trusted users and operators on a private application network.

In the camera example, B's certificate identifies B to A, Alice's ticket holds a slot at B, and the application's subscription policy determines whether Alice may see blurred video, unblurred video, or either. Those checks happen when B connects to A, when Alice binds at B, and when the application authorizes the requested representation. [Peer Transport](GUIDE.md#peer-transport) · [Subscriptions and Relays](GUIDE.md#subscriptions-and-relays)

## Applied Hardening

Receiving relay handles now check cluster lifetime before using cluster state. Shutdown invalidates that state under a lock shared by authorization checks. Subsequent reads return `UNAVAILABLE` with no payload, and the handle remains safe to close. Subscription changes also check that the ticket is currently bound before copying the requested targets. The code checks the binding again when committing the change so a concurrent close still wins.

The Linux transport suite passed in both modes. A local variant of the existing transport probe retained a relay through cluster destruction and checked that a subsequent read returned `UNAVAILABLE` without bytes. The TLS runs covered the version floor, missing or untrusted certificates, and DNS identity mismatches.

## Remaining Trust Boundaries

| Boundary | Review Finding | Required Work |
| --- | --- | --- |
| Booking delegation | The replicated destination authorizer verifies a committed key. Its current decision does not bind each operation to a specific authorized ingress or recovery actor. | Record which current worker may dispatch, inspect, or cancel each booking, and define how that delegation transfers after an ingress failure. Preserve retries that reach a different ingress. |
| Forwarded authority commands | Worker and voter authentication establishes who sent the command. Some forwarded mutation families rely on the cluster trusting the authenticated worker and on the state machine's transition checks. | Carry caller context into command authorization. Define which operations a submitting worker, source owner, recovery actor, and local administrator can perform. Use the same policy for local and forwarded submissions. |
| Resource accounting | The transport bounds relay chunk size and subscriber queues. Exact retry histories can continue growing after sessions close, and the number of relay and authority work items needs a separate budget. | Bound outstanding work per trusted peer and per process. Give any retry-retention or compaction policy an explicit fencing rule so a forgotten ID cannot silently become a new operation. |
| Recovery and deployment | Membership records describe allowed processes. Certificate rotation, long partitions, and compromised trusted workers require a wider deployment review. | Exercise certificate replacement with live traffic. Test membership and relay decisions during sustained quorum loss. Keep Raft within its trusted voter model. |

The source state machine already checks the attempt and revision for dispatch and observations. The host still supplies origin-side inactivity evidence. Before narrowing authority permissions, distinguish owner-only acquire and ready observations from legitimate retirement evidence reported by a recovery worker.
