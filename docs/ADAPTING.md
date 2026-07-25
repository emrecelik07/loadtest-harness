# Adapting the harness to your platform

This is the step-by-step guide for pointing the stack at **your** backend. The short version: you write one scenario file, produce a tokens file, and set a handful of environment variables. You should not need to touch anything in `pkg/`.

## 1. Map your platform's flow

Write down the actual sequence a real client performs. For an SSE-driven realtime app it almost always has this shape:

1. one or more **setup calls** (create/join/queue) — plain `POST`/`GET`
2. a **long-lived SSE stream** the server pushes state through
3. **reactions** to specific stream events (answer a question, vote, pick) — more `POST`s
4. a **terminal event** (`game_finished`, `FINISHED` status, etc.)

Open your web app's network tab, run through the flow once, and record: endpoint paths, request/response JSON shapes, the SSE `event:` names, and which auth mechanism the requests carry.

## 2. Solve auth (the only genuinely platform-specific problem)

The harness consumes a `tokens.json` — a JSON array of `{"access_token": "..."}` — one credential per simulated user. Producing it is on you, because it depends entirely on your auth stack. The usual options, in order of preference:

- **Script your login endpoint**: create N test users (DB seed or signup API), then loop a login call and collect the returned tokens.
- **Mint tokens directly**: if you own the JWT signing key of a test environment, generate N tokens for N synthetic user IDs.
- **Session table seeding**: insert N sessions/refresh tokens straight into the test DB.

Then tell the harness how to attach them: `AUTH_STYLE=cookie` + `COOKIE_NAME=...`, `AUTH_STYLE=bearer`, or `both`.

Two startup helpers are worth wiring in your scenario's `Init` (see `scenarios/duel`): `rt.ValidateTokens("/some/cheap/authed/endpoint")` purges dead tokens before they pollute your failure rate, and `rt.PrewarmAuth("/another/cheap/endpoint")` warms per-user auth caches so first-request latency doesn't masquerade as a load problem.

## 3. Write the scenario

Copy the closest reference:

- plain sequential flow → copy `scenarios/solo`
- queue-then-match → copy `scenarios/fast`
- multiple users must land in the same game instance → copy `scenarios/duel`
- roles/phases inside the match → copy `scenarios/tournament`

Then, in your copy:

1. Replace the `api*` constants with your endpoint paths.
2. Replace the payload/response structs with your JSON shapes.
3. Replace the `event*` constants with your SSE event names, and adjust the `switch` inside the `ReadSSE` handler.
4. Rename the package and the `Name()` string.
5. Register it in `cmd/worker/main.go`.

Conventions that keep the data honest:

- **Action names** (`"submit_answer"`, `"session_start"`) are your metric labels in Locust, Prometheus and the JSONL log. Keep them stable and few.
- Wrap every user-visible step in the **FlowTracer** (`StepStart`/`StepDone`, `Success`/`Fail`) — the `FLOW_SUMMARY` log lines and `loadtest_flow_outcomes_total` metric make funnel drop-off analysis trivial.
- Record **funnel events** at the three canonical points: `join_queue`, `match_found`, `match_completed`.
- Always check tokens out via `rt.Tokens.Get()`/`Put()` — never index into the pool yourself.
- Fire answer-type reactions in a **goroutine with `rt.ThinkTime()`** so the SSE read loop never blocks on your own simulated slowness.

## 4. Coordinating multiple simulated users (if your platform needs it)

If a game instance needs N users, the `duel` pattern is the one to copy: the host slot publishes N-1 copies of an invite onto a buffered channel; joiner slots do a non-blocking receive at flow start — got an invite → joiner, empty channel → become a host. Invites are timestamped and skipped when stale. Add a give-up timer for hosts (`LobbyFillTimeout`) that calls your platform's real "leave" endpoint, or unfillable lobbies will pin concurrency slots until the per-user deadline.

Caveat: the channel is per-worker-process, so host/joiner pairing happens within one worker. Size `W` accordingly (each worker gets `tokens/W` users, which must comfortably cover your lobby sizes).

## 5. Configure the run

1. `cp .env.example .env`, fill in target + auth.
2. Size `ACTION_TIMEOUT_SECONDS` **above your server's P95** for the profile you're testing (this stack ran 15s for spike, 35s for stress). Undersizing it is the #1 source of phantom failures: the client gives up on responses that were about to succeed.
3. Pick `W` so `tokens / W` ≥ the per-worker user count the master will assign (`USERS / W`).
4. Run `make loadtest-spike` / `make loadtest-stress` (or `make start` with explicit values).

## 6. Verify the pipeline before the big run

Do a 1-minute smoke test first: `make start SCENARIO=yours W=1 USERS=10 SPAWN_RATE=5 DURATION=1m`. Check that

- the Locust UI (:8089) shows your action names with sane latencies,
- Grafana (:3001) shows RPS and funnel counters moving,
- `logs/failures-worker0.jsonl` is empty or explains itself,

then scale up. Expect `context deadline exceeded` noise on SSE connects at the exact end of any run — that's in-flight connects being cut off by the duration expiring, not a bug.

## 7. Optional: server-side metrics next to the load metrics

If your target exposes Prometheus metrics behind an internal header/key, enable the `target-metrics-proxy` service (`COMPOSE_PROFILES=target-metrics`, `TARGET_METRICS_*` in `.env`) and uncomment the `target-server` job in `monitoring/prometheus/prometheus.yml`. Correlating server-side CPU/queue-depth with client-observed latency in one Grafana screen is where load tests stop being guesswork.
