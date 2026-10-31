# API reference

All money is in paise (int64). Writes need an `Idempotency-Key` header.

## Wallet service (port 8080)

| Request | Body | Reply |
| --- | --- | --- |
| `POST /wallets` | `{"owner":"uday"}` | 201 wallet |
| `GET /wallets/{id}` | | 200 wallet / 404 |
| `POST /wallets/{id}/credit` | `{"amount_paise":50000}` | 200 (`applied:false` = repeat); 400 / 409 |
| `POST /wallets/{id}/debit` | `{"amount_paise":20000}` | 200; 422 insufficient funds |
| `POST /transfers` | `{"from_wallet":"..","to_wallet":"..","amount_paise":1000}` | 201 new / 200 repeat; outcome in `status` |
| `GET /transfers/{id}` | | 200 transfer with step history / 404 |
| `GET /transfers?status=STUCK&since=...&limit=100` | | newest first |
| `GET /transfers/{id}/money` | | what happened in the ledger: debited / credited / refunded / reversed |
| `GET /transfers/{id}/rail` | | what the rail says for each payment id of this transfer |
| `GET /transfers/{id}/recovery-events` | | `RecoveryProposed`, `RecoveryVerified` / `RecoveryRejected`, `RecoveryExecuted` |

Transfer statuses: `COMPLETED`, `FAILED` (debit rejected, nothing moved), `COMPENSATED` (sender refunded),
`STUCK` (waiting for recovery), `ESCALATED` (handed to a human), `RUNNING`.

### Policy: what a new transfer does when the rail fails

`POST /admin/policy {"policy":"..."}` (or `RECOVERY_POLICY` in `.env`); applies to new transfers.

| Policy | Rail fails | Credit keeps failing |
| --- | --- | --- |
| `refund` (baseline 1) | refund sender | refund sender |
| `retry` (baseline 2) | retry after 1 s, 2 s, 4 s, then STUCK | STUCK |
| `escalate` (AI strategies) | STUCK at once | STUCK |

Every STUCK transfer is added to the Redis Stream `stuck-sagas`
(fields: `saga_id, step, policy, error, history, amount_paise, at`).

### Executor: `POST /transfers/{id}/actions` (STUCK transfers only)

| Action | Body |
| --- | --- |
| `retry_step` | `{"action":"retry_step"}` |
| `compensate` | `{"action":"compensate"}` |
| `reroute` | `{"action":"reroute","rail":"backup"}` (only at CALL_RAIL) |
| `partial_refund` | `{"action":"partial_refund","amount_paise":400}` |
| `escalate` | `{"action":"escalate","reason":"..."}` |

Add `"actor"` and `"reason"` to any action; both are saved in the history. The executor keeps the ledger
safe (no negative balances, nothing applied twice) but does not judge whether an action is wise; that is
the verifier's job.

### Checks

- `GET /admin/invariants` (`?saga_id=`, `?since=2026-10-24T10:00:00Z`, `&rail=false` skips rail lookups)
- `POST /admin/reconcile` marks completed transfers whose payment was later reversed as STUCK at step `RECONCILE`
- `GET /admin/stats` snapshot hit / miss counts

| Violation | Meaning |
| --- | --- |
| `rail_paid_but_refunded` | sender refunded (fully or partly) although the rail paid: money left twice |
| `delivered_but_rail_not_paid` | receiver credited although the rail rejected or reversed |
| `double_rail_payment` | the rail paid more than once for one transfer |
| `money_created` / `over_delivery` | a transfer gave back or delivered more than it took |
| `unsettled_terminal_saga` | a finished transfer still has money in flight |
| `negative_balance`, `snapshot_mismatch`, `conservation` | wallet-level problems |

## Recovery service (port 8000)

| Endpoint | Purpose |
| --- | --- |
| `GET /health` | status, strategy, model, experiment label, `llm_key_set` (never the key) |
| `GET/POST /admin/strategy` | `off`, `llm_no_verifier` or `llm_verified_memory` |
| `GET/POST /admin/ablation` | `{"hide_rail":true,"inject_rate":0.2,"use_memory":true,"seed":1}`; `{}` turns all off |
| `GET /admin/memory`, `POST /admin/memory/clear` | remembered fixes with hit counts; forget all |
| `POST /admin/verify` | dry run: `{"transfer_id":"..","action":"compensate"}`: would the verifier allow it, and why |
| `POST /admin/sweep` | handle every STUCK transfer now (safety net) |
| `POST /admin/llm_check` | one tiny AI call: is the provider accepting calls (quota check) |
| `GET /admin/stats` | handled, executed, AI calls, tokens, verifier verdicts, injected errors, rate-limit replies |

Experiment switches:

| Switch | What changes | What it measures |
| --- | --- | --- |
| `hide_rail` | the AI sees `"rail": "hidden..."`; the verifier still checks the real state | how much the AI relies on the rail's record |
| `inject_rate` | that share of AI plans is replaced by a random wrong action (never escalate), seeded | how many wrong plans reach the bank with vs without the verifier |
| `use_memory: false` | no memory lookups or stores | the verifier alone |

Injected plans are never stored in memory.

## Fake payment rail (port 9000)

| Endpoint | Purpose |
| --- | --- |
| `POST /pay` | make a payment (repeating one for the same `saga_id` returns the stored outcome) |
| `GET /payments/{saga_id}` | what really happened (ground truth) |
| `POST /admin/faults` | `{"modes":["timeout","reject"]}` queue, or `{"by_amount":{"1001":"timeout"}}` |
| `POST /admin/config` | `{"seed":42,"fault_rate":0.3,"weights":{"timeout":1}}`; also resets all state |
| `POST /admin/reset` | clear payments, logs and queue; restart the seed |
| `GET /admin/calls?limit=50`, `GET /admin/stats` | call log; counts by mode and state |

Fault for each payment, first match wins: `X-Fault-Mode` header, then `by_amount` (used once), then the
queue, then the seeded random generator.

## Console (port 8090, localhost only)

`/` simple demo, `/expert` every control. Its own API (`/api/status`, `/api/feed`, `/api/demo/transfer`,
`/api/bench/start`, `/api/results`, `/api/containers/{name}/restart`) is used by the page.
