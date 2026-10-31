# Development and benchmark internals

## Configuration (`.env`)

| Variable | Default | Meaning |
| --- | --- | --- |
| `LLM_BASE_URL` | Gemini OpenAI-compatible endpoint | any OpenAI-compatible API works |
| `LLM_MODEL` | `gemini-3.5-flash-lite` | |
| `LLM_API_KEY` | | never commit it; `.env` and `.env.*` are ignored by Git |
| `LLM_MIN_INTERVAL_S` | `4.5` | seconds between AI calls (free-tier per-minute limit) |
| `LLM_MAX_TOKENS`, `LLM_REASONING_EFFORT` | `1024`, `low` | |
| `STRATEGY` | `llm_no_verifier` | recovery strategy at start |
| `RECOVERY_POLICY` | `refund` | wallet policy at start |
| `POSTGRES_PASSWORD` | `ledgemind` | change for any shared deployment |

Runtime switches (policy, strategy, experiment switches) reset to these defaults when a container restarts.

## Tests

Start the stack first (`docker compose up -d`). From the `LedgeMind` folder:

```cmd
cd fake-rail && go test ./... && cd ..
cd wallet-service
set "DATABASE_URL=postgres://ledgemind:ledgemind@localhost:5432/ledgemind?sslmode=disable"
set "REDIS_ADDR=localhost:6379"
go test ./...
cd ..
docker run --rm --network ledgemind_default -e REDIS_ADDR=redis:6379 -v "%cd%\recovery-service:/app" -w /app python:3.12-slim sh -c "pip install -q -r requirements-dev.txt && python -m pytest -q"
```

Snapshot load benchmark: `cd wallet-service && go test -run ^$ -bench Load ./ledger`

## How the recovery service handles one stuck transfer

`llm_verified_memory`:
1. Look up memory for `service | step | error type | rail state`.
2. Otherwise ask the AI (temperature 0, JSON reply, parsed strictly into one of 5 actions; an unusable
   reply gets one repair attempt, then escalates).
3. Every plan goes through the verifier; a rejected plan goes back to the AI once with the reason; a
   second rejection escalates to a human.
4. Execute through the wallet's executor; remember an AI fix only if it executed and the invariants are clean.

`llm_no_verifier` executes the AI's first plan directly. A message is acknowledged only after it was handled;
after a crash the consumer re-reads its own pending messages, and `XAUTOCLAIM` takes over messages another
consumer left behind. A message that fails 3 times is escalated (dead letter). Each decision is one JSON line
in `bench/results/decisions.jsonl`.

## Benchmark harness (`bench/run.py`)

For each strategy (`static`, `retry`, `llm_no_verifier`, `llm_verified_memory`) the harness resets the rail
with the seed, sets the wallet policy and recovery strategy, clears memory, assigns each failure's fault to a
unique amount (so AI actions like reroute cannot shift later faults), sends the transfers, waits for partial
reversals, reconciles, waits for recovery, then scores every transfer against the rail's ground truth and the
invariants. Leftover STUCK transfers are escalated so the next strategy never sees them.

Safeguards: one tiny AI call before starting (stops at once if the quota is used up); a run where the AI
provider failed is marked `valid=0`; waiting stops after 3 minutes without recovery activity.

| File in `bench/results` | Contents |
| --- | --- |
| `failures_<seed>.csv` | the plan and correct resolution, written before anything runs |
| `run_<seed>_<strategy>[_<variant>][_n<N>].csv` | one row per failure (runs with n other than 100 get `_n<N>`) |
| `summary.csv`, `summary_by_fault.csv` | one row per run, appended; `variant`, tokens, injected errors, `valid` |
| `throughput_<seed>.csv` | fault-free transfers at a fixed rate, recovery idle vs busy |
| `decisions.jsonl` | every recovery decision |
| `paper/` | written by `aggregate.bat`: tables (CSV, LaTeX, `report.md`) and figures (PDF, PNG) |

`aggregate.py` uses only valid runs with n=100, the latest per seed / strategy / variant.

Prompt caching: the planner records `cached_tokens` from the provider's usage report (0 if not reported);
the benchmark reports `cached_tokens / prompt_tokens` as `cache_hit_pct`.

## Useful commands

| Command | What it does |
| --- | --- |
| `docker compose logs -f wallet-service` | follow one service's logs |
| `docker compose up -d --build recovery-service` | rebuild one service after a code change |
| `docker exec -it ledgemind-postgres psql -U ledgemind` | SQL shell |
| `docker exec -it ledgemind-redis redis-cli keys "memory:*"` | remembered fixes |
| `docker builder prune -f` | free the build cache (often several GB) |
| `docker compose down -v` | delete all data (database and Redis) |
