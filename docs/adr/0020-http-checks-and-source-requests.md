# ADR 0020: Shared HTTP checks, fixed check answers and direct source requests

## Status

Accepted. It changes the answers of `/serving`, `/ready` and `/metrics` under
failure or load, and how vmtier reaches its sources. Catalog schemas, pack
formats, object keys, metrics and the RPC are unchanged.

## Context

A security review found three weaknesses that the documented trust boundaries
reduce but do not remove.

- The HTTP listener has no authentication. `/serving`, `/ready` and `/metrics`
  each read the catalog for every request. With PostgreSQL, these reads share
  the 8 connections that queries use, so requests to the HTTP listener could
  make queries wait for a connection and fail.
- A failed `/serving` or `/ready` answered the catalog error. That text can
  name the database host, port or user.
- The reader read a pack index with a whole-object GET, bounded only by the
  object limit of the store (64 MiB). An object store that returned another
  object made a query buffer up to 64 MiB outside its work budget before the
  checksum refused it. Compaction and `catalog verify` read indexes and packs
  the same way.
- The export and verification requests used a client that follows redirects
  and the environment proxy. A source answer could send these requests to
  another host.

## Decision

- `/serving` and `/ready` each run one catalog check at a time. A request that
  arrives during a check receives the result of that check, so a request can
  receive a result that started up to 5 seconds before it. A check ends with
  the service, not with the request that started it; shutdown waits for it
  before the catalog closes.
- `/metrics` renders one scrape at a time and writes the answer after it gave
  up its turn. A scrape that waits 5 seconds for its turn answers HTTP 503.
- A failed catalog check answers the fixed text
  `catalog check failed; see the service log`. The error goes to the service
  log, at most once every 10 seconds for each endpoint. `/ready` still answers
  the missing coverage (tenant and window bounds), which `/metrics` also
  reports.
- The HTTP server has read, idle and header-size limits. It still has no limit
  on the number of connections: keep the listener on a trusted network.
- Stores offer a whole-object read with a size bound (`GetBounded`). The
  reader, compaction and `catalog verify` bound each index and pack read by the
  size that the catalog records. The request is still an ordinary GET, so the
  object-store counters keep their meaning.
- Source requests follow no redirect and ignore `HTTP_PROXY` and
  `HTTPS_PROXY`. A redirect answer fails like every other status that is not
  200. One client serves all passes of a process.

## Consequences

- A deployment that reached a source through an environment proxy, or through
  a redirect (for example HTTP to HTTPS), must configure the final source URL
  and a direct route.
- An operator who diagnoses a failed `/serving` reads the service log instead
  of the response.
- Under a flood of HTTP requests, health checks keep answering and queries keep
  their catalog connections; a scrape can answer 503 after its 5-second wait.
- Publication, leases, garbage collection, retention and the read path against
  them are unchanged, so the TLA+, Lean and Quint models are unchanged.
