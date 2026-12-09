# Load Test of the Read API

How many signed read requests one web container serves, what limits it first, and how to repeat
the measurement. Step 9 of the production-readiness plan.

## Result in short

- **One web container serves about 210 requests per second without the read cache and about
  300 with it**, at a realistic mix of token details, collection pages, search and wallet
  inventories. Not a single request failed in any run, up to 100 parallel connections.
- **The limit is the CPU of the web process, not MongoDB.** Node.js runs the server on one core,
  and that core sits at 100 % from about 10 parallel connections on. More connections only make
  requests wait longer: p95 grows from about 50 ms at 10 connections to about 440 ms at 100,
  while throughput stays flat.
- **The read cache takes most of the load off MongoDB.** Without it MongoDB used about 1.5 cores
  at full load, with it about 0.3. Collection pages and search come out of the cache almost
  every time; token details are spread over 50,000 tokens in this test, so most of them miss.
- **The profile shows no single hotspot.** CPU time is spread across Next.js request handling
  (17 %), Node.js internals (22 %), garbage collection (11 %) and the MongoDB driver (14 %). The
  application code itself is a few percent. Making one function faster would not change the
  picture.

What this means for production: as long as the API answers well under 200 requests per second,
nothing needs to change. If traffic grows past that, run a second web container (or more)
behind the proxy rather than optimizing code; MongoDB has room for several times the current
load once the cache is on.

## Measurements

Local run on 2026-12-09: web standalone build of `main` pinned to two CPU cores, MongoDB 8 in a
container limited to 2 cores and 0.5 GB WiredTiger cache, Redis 7, load generator on two other
cores. Data: 5 collections with 10,000 ERC-721 tokens each and 2,000 owners
(`npm run load:seed`). Mix: 45 % token detail, 30 % collection token list, 15 % search,
10 % wallet inventory. 20 s per run after a warm-up.

| Read cache | Connections | Requests/s | p50 ms | p95 ms | p99 ms | Errors | Web CPU | MongoDB CPU |
|---|---|---|---|---|---|---|---|---|
| off | 10 | 211 | 41 | 91 | 121 | 0 | 100 % | 127 % |
| off | 50 | 215 | 227 | 300 | 350 | 0 | 100 % | 147 % |
| off | 100 | 212 | 467 | 601 | 704 | 0 | 99 % | 153 % |
| on | 10 | 262 | 38 | 53 | 61 | 0 | 111 % | 29 % |
| on | 50 | 302 | 158 | 227 | 263 | 0 | 109 % | 27 % |
| on | 100 | 299 | 310 | 438 | 479 | 0 | 108 % | 29 % |

With the cache on, collection lists and search were hits in 98 to 100 % of requests, token
details in 4 to 13 %, wallet inventories in 20 to 50 % (the hit rate grows as the run goes on).
Web memory stayed between 400 and 500 MB, Redis below 200 MB.

These are relative numbers. The production server has different CPUs, and there the proxy and
TLS add a few milliseconds, but the shape holds: one web process tops out at a few hundred
requests per second, and the cache moves the load off MongoDB.

## Repeat it

The scripts are in `scripts/load-test/`.

### Locally or against a staging database

```bash
# empty database, validators and indexes first
export MONGODB_URI=mongodb://localhost:27017 MONGODB_DATABASE=nft_load_test
npm run db:init
npm run load:seed           # refuses to touch a database that already holds tokens

# start the web app against nft_load_test, then:
LOAD_BASE_URL=http://localhost:3000 \
LOAD_CLIENT_ID=<id> LOAD_API_KEY=<key> LOAD_API_SECRET=<secret> \
LOAD_CHAIN_ID=8453 \
LOAD_CONTRACTS=0xc000000000000000000000000000000000000001,0xc000000000000000000000000000000000000002 \
LOAD_OWNERS=0xab00000000000000000000000000000000000001,0xab00000000000000000000000000000000000002 \
LOAD_CONCURRENCY=50 LOAD_DURATION_SECONDS=30 \
npm run load:run
```

`READ_CACHE_ENABLED=false` on the web app gives the uncached numbers. `LOAD_SCENARIO=detail`
(or `list`, `search`, `wallet`) tests one endpoint alone.

### Against production

Only with care: the test puts real load on the live system.

1. Create a dedicated client with a rate limit above the planned rate, so the run does not
   measure 429s, and delete or disable it afterwards:
   `npm run api:create-client -- --client-id load-test --scopes tokens:read,search:read,owners:read --rate-limit 100000`
2. Pick real contracts and owners from the database for `LOAD_CONTRACTS`, `LOAD_OWNERS` and a
   matching `LOAD_TOKEN_ID_MAX`.
3. Run from a machine in the same data center, at a quiet time, starting with
   `LOAD_CONCURRENCY=5` and 15 s. Watch Better Stack, Sentry and `docker stats` while it runs.
4. Set the client to `--status disabled` with `--rotate` afterwards, or remove it.

### Notes on signing

Every request is signed with a millisecond timestamp plus a per-request counter
(`1765312345678.42`). The server accepts that, and it keeps two identical requests in the same
second from colliding in the replay guard, which a seconds timestamp would cause at load.

Encode query strings with `URLSearchParams` (spaces as `+`). The server verifies the signature
against the query as Next.js re-serializes it, so a space sent as `%20` fails with
`invalid_signature`.
