# ADR 0004: Per-User Read of the Primary Homeserver

## Status

Proposed — 2026-12-01

## Context

The primary homeserver is read in bulk: one `/events/` stream and one cursor for every
user. The bulk read skips the events of a user whose `HOSTED_BY` mapping is stale or
points to another homeserver, and the cursor moves past them. Nothing reads them again.

A user who leaves the primary and comes back loses data: until the resolver's next
visit (up to `hs_resolver_ttl`, 1 h by default) their mapping is still stale, so what
they write on the primary meanwhile is skipped for good. A user who moves to the
primary from another homeserver would lose the same, once the watcher follows a user's
record. External homeservers have no such loss: each user is read from their own cursor.

## Decision

A user the bulk read has skipped an event of is read **per user** on the primary from
then on, through `/events-stream` and their own cursor.

- **The bulk read marks the user, at the skip.** It adds them to the homeserver's
  `PerUserRead` set (a Redis sorted set per homeserver) with the cursor the batch was
  requested from. It is the one reader that knows an event was skipped, and the set's
  only writer. From then on it applies none of that user's events while they have a
  `HOSTED_BY` edge, whatever the edge says.
- **The external loop reads them.** `KeyBasedEventProcessorRunner` lists the primary,
  first, while its set has members, and reads only those mapped to the primary, each
  from the later of their own cursor and the one they were left with. `/events/` and
  `/events-stream` page by the same event id, so for a user left with an edge nothing
  is replayed and nothing is missed.
- **A user is never handed back to the bulk read.** There is no handover back to get
  wrong.
- **A left user with no edge stays with the bulk read until they have one.** The
  per-user read finds its users by their edge to the homeserver, so it cannot reach a
  user skipped before they were ever mapped. The bulk read checks for the edge at each
  of their events and stops applying them once it is there. The per-user read then
  starts at the cursor they were left with, so it replays, in order, the events the
  bulk read applied meanwhile.
- **The primary's per-user read is outside `monitored_homeservers_limit`.** The left
  users have no other reader, so it runs whatever the limit, a limit of 0 included.

## Consequences

- A user who returns to the primary, or moves to it, keeps what they wrote there before
  Nexus noticed.
- A left user is indexed at the external loop's pace and under its backoff: after an
  error or a spent budget on the primary's per-user read, they wait as the users of a
  third-party homeserver would, doubling up to `max_backoff_secs`.
- A long per-user pass of the primary can delay the third-party homeservers by its
  budget. It never delays the bulk read.
- The set only grows. It also takes users hosted elsewhere who still write to the
  primary: one member each and an id in the per-tick graph lookup, with no homeserver
  read. The loop asks for the set's size on each tick and reads its members only for
  the primary's own run, 10,000 per reply.
- A user left without an edge has their events since the skip applied twice once they
  are mapped: by the bulk read, then again by the per-user read, in order, which the
  handlers tolerate. The event the bulk read is applying when the edge appears can be
  applied by both reads at once.
- Events skipped before this change are not recovered: nothing recorded them.

## Alternatives Considered

| Alternative | Why not |
|---|---|
| Hand the user back to the bulk read once the per-user read has caught up | A second handover between two readers with separate cursors, where an event can be lost or applied twice; the one handover that exists, of a user mapped after their skip, replays in order instead |
| Mark the user where their mapping changes, not at the skip | Misses the stale case: the mapping does not move, yet events are skipped |
| Run the per-user read in the primary's own loop | A long per-user pass would delay the bulk read of every other user |
| A separate task for the primary's per-user read | One more runner to schedule and watch; the external loop already has the per-user cursors, the budget and the backoff |
