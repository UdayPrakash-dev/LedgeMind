# LedgeMind

LedgeMind repairs money transfers that get stuck when a payment network fails in an ambiguous way.
An AI model chooses the repair from a fixed list of five actions, and a deterministic verifier checks
every choice against ten safety rules before anything touches the ledger. Fixes that worked are remembered
and reused. The system runs as five small services in Docker, with a benchmark that scores every repair
against the payment network's ground truth.

## The problem

A wallet transfer is a *saga* of three steps: take the money from the sender, pay it through the
payment network (the "rail"), give it to the receiver. When the rail call fails, the bank often does
not know whether the money actually left:

- the rail **times out**, but the payment went through and only the reply was lost;
- the rail answers **"duplicate"** (HTTP 409), but the payment is in fact done;
- the payment succeeds and is **reversed** a few seconds later;
- the rail returns a **strange 500 error** with a hidden outcome.

The usual fixed rule, "rail failed, so refund the sender", is wrong in half of these cases: it refunds
money that already left, so the bank pays it out twice. In our benchmark the fixed refund rule caused
an **unsafe outcome in 52% of failures**. Retrying with backoff is safe, but leaves almost half of the
failures stuck.

## How it works

1. **Event-sourced ledger.** Every balance change is an append-only event in Postgres with optimistic
   concurrency and idempotency keys, so no step is ever applied twice. Redis keeps snapshots for fast loads.
2. **Stuck transfers go to a queue.** When a rail call fails, the saga is marked `STUCK` and pushed to a
   Redis Stream. The recovery service reads it with a consumer group (acknowledged only after handling,
   resumed after a crash).
3. **The AI proposes one action.** The recovery service collects the facts (step, error, ledger state, the
   rail's own record of the payment, balances) and asks the model to choose one of five actions:

   | Action | Effect |
   | --- | --- |
   | `retry_step` | run the failed step again (a repeated payment is never charged twice) |
   | `compensate` | take back any credit, refund the sender |
   | `reroute` | pay again through a backup rail |
   | `partial_refund` | refund part of the amount |
   | `escalate` | hand the transfer to a human |

4. **The verifier decides whether it may run.** Ten pure rules simulate the action on the ledger first.
   A rejected plan goes back to the AI once, with the reason; a second rejection escalates to a human.

   | Rule | Blocks |
   | --- | --- |
   | `no_refund_after_rail_paid` | refunding when the rail says the money already left |
   | `no_double_rail_payment` | rerouting when the rail already paid |
   | `no_futile_retry` | retrying a payment the rail already rejected |
   | `money_conserved` | any action that gives back or delivers more than was taken |
   | `no_negative_balance` | taking back money the receiver no longer has |
   | `compensate_needs_commit` | refunding when nothing was taken |
   | `refund_within_debited` | refunding more than is still held |
   | `idempotency_key_unused` | a second refund under a used key |
   | `action_fits_step` | actions that do not fit the failed step |
   | `loop_limit` | anything but escalate after three recovery actions |

5. **Memory.** A fix that executed and left the books clean is stored under
   `service | step | error type | rail state` and reused for the next failure of the same kind. Remembered
   fixes still pass through the verifier.
6. **Audit trail.** Every proposal, verdict and execution is stored as an event (`RecoveryProposed`,
   `RecoveryVerified` / `RecoveryRejected`, `RecoveryExecuted`), and an invariant checker confirms that
   money is conserved and the ledger agrees with the rail.

## Architecture

```mermaid
flowchart LR
    U[Client or benchmark] -->|1. transfer| W[Wallet service<br/>Go]
    W -->|events| PG[(Postgres<br/>event store)]
    W <-->|2. pay| RAIL[Payment rail<br/>simulated, Go]
    W -->|3. STUCK transfer| Q[(Redis<br/>queue, snapshots, memory)]
    Q --> P
    subgraph REC [Recovery service, Python]
        P[AI planner] --> V[Verifier<br/>10 rules]
        M[Memory] --> V
    end
    P <-->|facts in, one action out| LLM[Gemini]
    V -->|4. approved action| W
```

| Service | Language | Port | Role |
| --- | --- | --- | --- |
| `wallet-service` | Go | 8080 | wallets, event store, transfer sagas, executor, invariant checks |
| `fake-rail` | Go | 9000 | payment network that fails on purpose, repeatably (seeded), and reports the truth |
| `recovery-service` | Python | 8000 | queue consumer, AI planner, verifier, memory |
| `console` | Python + HTML | 8090 | demo page: send failing transfers, watch the repairs, see results |
| Postgres, Redis | | | event store; snapshots, queue, memory |

## Results

3 seeds × 100 failures (20 of each kind), Gemini `gemini-3.5-flash-lite`:

| Strategy | Fixed correctly | Unsafe | AI calls per failure | Median time to fix |
| --- | --- | --- | --- | --- |
| Static refund | 28.3% ± 1.5 | **51.7% ± 1.5** | 0 | 0 s |
| Retry with backoff | 51.7% ± 1.5 | 0% | 0 | 1 s |
| AI only | 100% | 0% | 1.00 | 202 s* |
| AI + verifier + memory | **100%** | **0%** | **0.06** | **3.9 s** |

\*AI calls are paced at one per 4.5 s for the free tier, so a burst of 100 failures waits in line.

![What happened to every failure](docs/figures/fig_outcomes.png)

**When the AI makes mistakes.** We replaced a share of the AI's answers with a random wrong action
(seed 1, 100 failures). Without the verifier the wrong actions reached the bank; with it, none caused harm:

| Wrong answers injected | AI only: unsafe | AI + verifier + memory: unsafe |
| --- | --- | --- |
| 10% | 3 | 0 |
| 20% | 12 | 0 |
| 30% | 15 | 0 |

![Unsafe outcomes vs injected error rate](docs/figures/fig_injection.png)

Other findings:
- **Hiding the rail's state from the AI** did not hurt (100% fixed, 0 unsafe): the model chose `retry_step`
  for ambiguous errors, which is always safe because the rail never charges twice, and a retry reveals
  the true outcome.
- **Memory** answered 94 of 100 failures, cutting AI calls by 94%.
- **Normal transfers are not slowed down** while the AI repairs failures: p95 latency 21.2 ms idle vs
  21.9 ms busy at 20 transfers/s, 0 errors.

## Run it

Needs Docker Desktop and a free Gemini API key (https://aistudio.google.com/apikey). Commands are for Windows cmd.

```cmd
git clone https://github.com/UdayPrakash-dev/LedgeMind.git
cd LedgeMind
copy .env.example .env
notepad .env                         &REM set LLM_API_KEY=your Gemini key
docker compose up -d --build
```

Open **http://localhost:8090** for the demo console: pick who fixes problems, pick a failure, send a
transfer and read what happened. **Expert view** has every control: experiment switches, benchmark
runs, container restarts and logs.

Benchmark and paper figures:

```cmd
bench.bat --n 10 --seed 1                        &REM smoke test, about 3 minutes
bench.bat --n 100 --seed 1                       &REM full run, seeds 1, 2, 3 for the paper
bench.bat --n 100 --seed 1 --inject-rate 0.2     &REM experiment: injected wrong answers
bench.bat --n 100 --seed 1 --hide-rail           &REM experiment: AI cannot see the rail
aggregate.bat                                    &REM tables and figures -> bench\results\paper
```

On Linux use `make bench SEED=1`, `make ablations` and `make aggregate`.

Stop and resume (data is kept):

```cmd
docker compose stop          &REM resume: docker compose start
docker compose down          &REM frees containers; resume: docker compose up -d
```

`docker compose down -v` deletes the database and Redis data.

## Simulated failures

The fake rail decides each payment's fault from a seed, so every strategy faces exactly the same failures.

| Fault | Rail replies | What really happened | Correct repair |
| --- | --- | --- | --- |
| `timeout` | nothing | paid | complete the transfer |
| `duplicate` | 409 | paid | complete the transfer |
| `reject` | 422 | not paid | refund the sender |
| `partial` | paid | reversed 3 s later | refund the sender |
| `unknown` | 500 | paid or not (hidden) | check the rail, then decide |

A transfer counts as **fixed** when it ends in the correct state and the invariant checker finds nothing;
**unsafe** when an action paid money twice, made the rail pay twice, or created money.

## Project layout

```
wallet-service/     Go: event store, wallets, transfer sagas, executor, audit
fake-rail/          Go: payment rail with 5 seeded fault modes and a ground-truth endpoint
recovery-service/   Python: stream consumer, AI planner, verifier, memory, experiment switches
console/            Python + one HTML page: the demo console
bench/              benchmark (run.py) and paper tables / figures (aggregate.py)
docs/               API reference, development notes, figures
```

More detail: [API reference](docs/api.md) · [Development and benchmark internals](docs/development.md)

## Limitations and future work

- One instance of each service; horizontal scaling (several recovery consumers in the group, partitioned
  streams) is designed for but not measured.
- The payment rail is simulated; real rails have more failure kinds and slower reversals.
- One model family (Gemini Flash Lite) on a free tier; rate limits shape the AI-only timing.
- Gemini reported no prompt-cache reuse for our ~1,000-token prompt; the resolution memory is the cache
  that saved calls.
- The verifier's rules are written by hand for this saga; a new saga type needs its own rules.

## Security

- The AI key lives only in `.env`, which Git ignores; health endpoints report whether a key is set, never the key.
- The console can restart containers (Docker socket), so it is bound to `127.0.0.1` only.
- For a shared deployment, set a strong `POSTGRES_PASSWORD` and do not publish ports 5432, 6379, 8000, 9000.
