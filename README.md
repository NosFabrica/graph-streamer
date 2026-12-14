# graph-streamer

Keeps Brainstorm's trust graph in sync with the search relay (`wss://search.brainstorm.world`):
follows, mutes, reports and kind-10040 designations, written as Neo4j edges.

It replaces neofry's router and transferer, the `strfry:events` Redis list, brainstorm_server's
`process_strfry_event` consumer, and the `kind3Backfill` / `reportBackfill` workarounds.

**Status: rehearsed, not deployed.** Unit tests, an [end-to-end suite](E2E.md), and a rehearsal
against the real relay on 2026's slice. Not yet run at production size. Defaults to `DRY_RUN=true`.

## How it works

```
search relay ── live REQ ──▶ apply (newer list replaces; report adds) ──┐
                                                                         ├─▶ Neo4j
search relay ◀─ daily NIP-77 audit ─▶ recompute authors from the relay ─┘
```

- **Live stream:** one long-lived subscription; new lists and reports are applied as they arrive.
- **Audit:** every 24 h, each kind is reconciled with the relay. Missing events are downloaded;
  events the relay no longer holds (deletions, vanishes, expiries) trigger a rebuild of that author.
- **No local event store.** The relay is the store. Each author's node records which events its
  edges came from, and that is what the audit compares.

Deletions take effect at the next audit. Details, safety guards and rehearsal numbers:
[DESIGN.md](DESIGN.md).

## What it writes

These names are a contract with brainstorm_server and the GrapeRank worker.

**Neo4j edges**, from `(:NostrUser {pubkey})`:

| edge | from | rule |
|---|---|---|
| `FOLLOWS` | newest kind 3 | `p` tags: lowercased, 64-hex only, deduplicated |
| `MUTES` | newest kind 10000 | public `p` tags, same rule |
| `REPORTS` | every kind 1984 the relay holds | `p` tags of user reports only (a report with an `e` tag is about a note) |
| `DESIGNATES` | newest kind 10040 | public rows named `<kind>[:<tag>]`, never the author's own key |

**User ids:** every node this service creates carries `user_id`, its id from `nostr_user` in
the Scorecard database (the server owns that table). Ids for everyone a batch names are
committed there before the Neo4j transaction, which sets `user_id` only where a
node has none. An id is never overwritten: a node holding a different one is left and logged.

**Compromised keys** (`compromised_pubkey` in the server's domain database, read every `MARKS_EVERY_SECONDS`):
such a key's events are recorded in the bookkeeping and make no outgoing edge. A key marked or
unmarked is recomputed at the next read; unmarked, its lists come back from the relay.

**Neo4j bookkeeping**, on the author's node, in the same transaction as the edges:
`follows_event`/`follows_at`, `mutes_event`/`mutes_at`, `designations_event`/`designations_at`
(id and `created_at` of the list the edges came from), and `report_events`
(`"<created_at>:<id>"` per report, note reports included).

**Redis:** nothing is written there. The GrapeRank worker and the server read the graph from
Neo4j; Redis is only where the hold is read.

**Hold:** nothing is written while Redis holds `ingest:hold` (the server's key; an operator sets
and deletes it). The live stream
takes no further batch and its resume point does not move; writing resumes when the key goes.

**Own state:** one `(:GraphStreamerState {name: "graph-streamer"})` node (resume point, audit
report). See [DESIGN.md](DESIGN.md#state-node).

## Running

```sh
./gradlew test
./gradlew run   # needs the environment below
```

| variable | default | |
|---|---|---|
| `NEO4J_URL`, `NEO4J_USERNAME`, `NEO4J_PASSWORD` | — | same names as the GrapeRank worker |
| `REDIS_HOST`, `REDIS_PORT` | — | read for `ingest:hold` only |
| `SEARCH_RELAY_URL` | `wss://search.brainstorm.world` | |
| `DRY_RUN` | `true` | `false` writes the graph; any other value stops the boot |
| `SCORECARD_DB_HOST`, `SCORECARD_DB_PORT`, `SCORECARD_DB_NAME`, `SCORECARD_DB_USER`, `SCORECARD_DB_PASSWORD` | — | the Scorecard database (`nostr_user`); required with `DRY_RUN=false`, never read in a dry run |
| `DOMAIN_DB_HOST`, `DOMAIN_DB_PORT`, `DOMAIN_DB_NAME`, `DOMAIN_DB_USER`, `DOMAIN_DB_PASSWORD` | — | the server's domain database (`compromised_pubkey`, read only); required with `DRY_RUN=false`, optional in a dry run |
| `MARKS_EVERY_SECONDS` | `60` | how often compromised keys marked or unmarked are followed |
| `AUDIT_EVERY_HOURS` | `24` | `0` turns the audit off |
| `AUDIT_RETRY_MINUTES` | `30` | retry delay for an incomplete audit |
| `AUDIT_SINCE` | unset | epoch seconds: audit only events from then on (rehearsal, partial rebuild) |
| `AUDIT_WINDOW` | `50000` | events per reconcile window |
| `AUDIT_MAX_DELETES` | `10000` | max absent events acted on per kind per audit; `0` = no limit |
| `LIVE_RESUME_POINT_SECONDS` | `60` | how often the live resume point is saved |
| `PROJECT_BATCH` | `200` | authors per recompute read |

Run exactly **one replica**: it must be the only writer of these edges. It needs the
`NostrUser.pubkey` and `NostrUser.user_id` uniqueness constraints (it creates them if missing)
and the server's `nostr_user` table. CI publishes
`ghcr.io/nosfabrica/graph-streamer` on every push (branch, `sha-<short>`, `latest` on `main`).

## Cutover

1. Deploy with `DRY_RUN=true` beside the server's consumer and read the first audit's counts.
2. Set `DRY_RUN=false`; the server's consumer stays on, both writing lists by the newer rule.
   Check with `tools/verify`.
3. Retire neofry's router, the transferer and the backfill jobs.

Kind 39999 (Trusted Lists) is not handled yet and blocks retiring neofry. Step-by-step notes:
[DESIGN.md](DESIGN.md#cutover).
