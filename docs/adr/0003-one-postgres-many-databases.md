# ADR-0003: One Postgres container, five isolated databases

**Status:** Accepted
**Date:** 2026-08-09
**Deciders:** Pratham

## Context

Microservices must not share a schema. But five separate Postgres containers on
a laptop, alongside Kafka and five Node services, is eleven containers for a
demo.

## Decision

I'm running one `postgres` container. Five databases (`orderdb`, `sagadb`, `paymentdb`,
`inventorydb`, and a reserved `notificationdb`), five roles, each role granted
`CONNECT` on exactly its own database. No cross-database grants, no
`postgres_fdw`, no `dblink`.

## Options considered

### Option A: One container, five databases

| Dimension | Assessment |
|---|---|
| Isolation | Logical: enforced by roles, not by process |
| Resource cost | ~1 process tree, one shared buffer pool |
| Realism | Good – a shared cluster with per-service DBs is a common real deployment |
| Failure isolation | Weak – one container down takes all five out |

**Pros:** compose stays readable. Postgres semantics are preserved, so the
outbox relay can use `FOR UPDATE SKIP LOCKED` and the inbox can use `ON
CONFLICT DO NOTHING`. Those are the idioms I want to exercise.

**Cons:** shared blast radius. Splitting it later is a change to five
connection strings.

### Option B: Five Postgres containers

**Pros:** full isolation, matches the purist reading of the pattern.
**Cons:** five more containers, five more healthchecks, five more volumes, and
noticeably slower cold start on a demo machine. No extra insight into the
distributed-systems problems I care about.

### Option C: SQLite per service

**Pros:** zero extra containers.
**Cons:** single-writer locking makes the outbox relay a toy and hides the
concurrency questions I'm trying to work through. No `SKIP LOCKED`, so a
multi-instance relay is impossible. Rejected.

## Trade-off analysis

The property I need is *no shared schema and no cross-service queries*.
Role-scoped databases enforce that as strictly as separate containers do – a
service physically cannot read another's tables. Separate containers add
failure isolation, which is an operational property that doesn't matter on a
laptop.

SQLite fails on a different axis. It removes the database features the outbox
and inbox patterns are built on, so it changes what I'm able to build rather
than just how it deploys.

## Consequences

- Easier: fast `docker compose up`, one volume to reset, readable compose.
- Harder: cannot demonstrate per-service DB failure independently; must be
  disciplined about never using a superuser connection string in a service.
- Revisit if: I need to demo one service's database failing while the others
  keep running, or if load ever gets high enough that one service can saturate
  the shared instance. A single container means one service's runaway
  concurrency becomes everyone's outage (DESIGN.md §9.3).

## Action items

1. [ ] `init.sql` creating five databases + five roles with least-privilege
   grants.
2. [ ] Each service gets its own `DATABASE_URL` with its own role – never the
   `postgres` superuser.
3. [ ] Add a test asserting that `orderdb`'s role cannot connect to `paymentdb`,
   so the isolation is verified.
