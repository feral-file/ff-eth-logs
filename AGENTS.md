# AGENTS.md - FF Eth Logs

Top-level repo contract for coding agents.

Tool adapter: `opencode.json` (uses `prompts/code-review.md`).

## Purpose

`ff-eth-logs` keeps a PostgreSQL warehouse of Ethereum mainnet NFT-related event logs (ERC-721 `Transfer`, ERC-1155 `TransferSingle`/`TransferBatch`/`URI`, EIP-4906 `MetadataUpdate`/`BatchMetadataUpdate`, and CryptoPunks events) and serves them over an HTTP JSON-RPC endpoint that mimics `eth_getLogs` exactly (plus `eth_blockNumber` and `eth_chainId`). A background job follows the chain head (WebSocket `newHeads` with a confirmation lag) and a one-off `backfill` command loads a Parquet export. The Feral File indexer service uses it in place of a vendor RPC for historical log queries.

## Engineering principles

Follow [Canon's engineering principles](https://github.com/feral-file/canon/blob/main/reference/engineering-principles.md) (the 5-step algorithm: question requirements, delete, simplify, shorten the cycle, automate last) and Canon's Error Correction Culture: PRs have no named approver or merge gate; safety comes from checks, harnesses, and fast correction.

- **Simplicity by default:** Default to the simplest design that meets correctness and reliability for our current scale (one internal consumer, Ethereum mainnet only). Treat added complexity as a last resort.
- **Reliable and transparent behavior:** Make degraded or missing state explicit; errors must be clear and actionable; avoid silent failure paths.
- **Coding style:** Follow standard Go style and Go doc conventions. Add doc comments for changed Go functions; for non-trivial functions capture `Reason:`, `Trade-offs:`, and `Constraints:` so future sessions understand why the current shape exists. Reduce branching and nesting — the strict lint profile enforces cyclomatic/cognitive complexity and function/file length.

## Authoritative docs

- `README.md` — repo overview, quick start, and component map
- `docs/api_design.md` — JSON-RPC surface, `eth_getLogs` parity rules, and contract evolution
- `docs/operations.md` — deployment, backfill, reorg, catch-up, and re-export runbooks
- `db/init_pg_db.sql` & `db/migrations/` — persistence schema and migrations
- `tools/export/warehouse_extract.sql` & `tools/export/make_manifest.py` — BigQuery export and manifest scripts
- `.github/workflows/lint.yaml`, `.github/workflows/test.yaml`, `.github/PULL_REQUEST_TEMPLATE.md` — CI and PR structure

## Non-negotiable boundaries

- **No auth / private network only:** The endpoint has no authentication, TLS, or rate limiting. It must bind on the private backend network only (`server.host` defaults to `0.0.0.0` inside the container; never publish port 8545 outside that network).
- **RPC URL redaction & SQL safety:** `ethereum.websocket_url` carries the provider API key in its path. Always reduce it with `chain.endpointForLogs` in log fields and `chain.RedactURLs` on error values before logging, returning, or forwarding to Sentry; never log the raw URL elsewhere. Query parameters travel as `bytea[]` bind parameters (`logstore.buildFilter`), never interpolated.
- **Coverage interval & consistency:** `ingest_cursor` holds a contiguous interval `[coverage_start, block_number]` that never moves ahead of stored data. `WriteRange` refuses non-contiguous ranges (`ErrCoverageGap`), missing `eth_blocks` rows, or mismatched/missing `blockHash` pairings; `rewind` refuses to go below `coverage_start`. Shallow reorgs are absorbed by `ethereum.confirmation_blocks`; deep reorgs rewind to a verified common ancestor (fatal past 1,024 blocks or below coverage).
- **Durable maintenance lock:** `backfill` holds the maintenance lock exclusively and sets `warehouse_state.maintenance` before mutating published coverage (cleared only by a verified `finish` against source-generated `manifest.json`). Every API read snapshot takes the lock shared and checks the flag so readers — including API-only replicas or after an interrupted reload — receive a scope error rather than partial partitions.
- **Mainnet-only enforcement & fatal ingestion failures:** `ethereum.chain_id` must be `1` (`config.Validate`), and ingestion checks `eth_chainId` at startup before reading the cursor. Ingestion failures (provider errors after retry budget, `newHeads` silence past `ethereum.head_timeout`, catch-up past `ethereum.max_catchup_blocks`) are fatal by design so the supervisor restarts from the cursor.
- **Event set & wire parity:** `eventset.Keep` (tail ingestion) and the `WHERE` clause in `tools/export/warehouse_extract.sql` (backfill) must stay in lock-step. Keep `eth_getLogs` wire shapes and verbatim error strings aligned with go-ethereum (`internal/rpcapi`); scope errors must remain `-32000 out of warehouse scope: …` (never containing `range`, `limit`, or `too many`), result-cap errors keep `query returned more than N results`, and `eth_blockNumber` returns the warehouse head, not the chain tip.
- **Package boundaries:** `chain` talks to upstream RPC, `logstore` talks to PostgreSQL, `rpcapi` only reads from `logstore`, and `eventset` is the single definition of stored signatures and topic shapes.

## Repo-specific change rules

- When interfaces with `//go:generate mockgen` are added, changed, or removed, regenerate mocks under `internal/mocks` with `go generate ./...`. Do not edit generated mocks manually.
- For DB schema changes, add a sequentially numbered migration under `db/migrations/`, mirror the change in `db/init_pg_db.sql` (keeping secondary index DDL byte-identical to `logstore.SecondaryIndexes`), and update integration-test fixtures in the same change.
- Changes to the served event set must keep `internal/eventset`, `tools/export/warehouse_extract.sql`, and `docs/api_design.md` aligned.
- Update `docs/` and `README.md` when behavior, setup, or operations materially change.

## Verification

Primary verification command:

```bash
make check
```

Runs `imports` (`goimports`), `fmt-check` (`gofmt -s -l`), `lint` (`golangci-lint`), `test` (unit tests, `go test -cover ./...`), and `test-integration` (full suite, `go test -tags=integration -cover ./...`, requiring PostgreSQL via testcontainers or `TEST_DB_*`). Run `make fmt` to apply `gofmt -s -w` fixes.

Keep coverage non-regressing versus `main` (call out and explain any necessary exception in the PR). If full verification cannot run locally, state exactly what blocked it and what was run instead.

## Review and PR conventions

- For non-trivial changes, run one fresh-context review using `prompts/code-review.md` (generated from Canon's `reference/review-contract.md`; never edit it by hand). Findings and verdicts are observability for the named human change owner, never a prerequisite for commit, push, PR creation, merge, or release.
- Use `.github/ISSUE_TEMPLATE/` for issues and `.github/PULL_REQUEST_TEMPLATE.md` for PR descriptions.
- Use Conventional Commits: `<type>(<optional-scope>): <description>` (`feat`, `fix`, `refactor`, `test`, `chore`, `docs`, `build`, `ci`, `perf`, `style`).
