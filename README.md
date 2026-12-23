# Distributed SSE Load-Test Harness

![demo](docs/demo.gif)

A distributed load-testing stack for **realtime, SSE-driven backends** — matchmaking, lobbies, live quizzes, multiplayer games — built as a hybrid of a **Python Locust master** and **Go worker binaries** (via [boomer](https://github.com/myzhan/boomer)), with Prometheus + Grafana observability baked in.

It was battle-tested driving **10,000 concurrent simulated players** (each holding a long-lived SSE connection while POSTing answers) against a production quiz platform. The platform-specific flows now live in `scenarios/` as reference implementations; everything else is generic and reusable against **your** backend by implementing one small interface.

```
                      ┌────────────────────┐
                      │  Locust master (py) │  web UI :8089
                      │  dummy.py (no-op)   │  run control: -u / -r / -t
                      └─────────┬──────────┘
                     ZeroMQ 5557│ (Locust master/worker protocol)
        ┌───────────────┬──────┴────────┬───────────────┐
   ┌────┴─────┐    ┌────┴─────┐    ┌────┴─────┐         │
   │ worker0  │    │ worker1  │    │ workerN  │   Go binaries (boomer)
   │ SCENARIO │    │ SCENARIO │    │ SCENARIO │   one image, scenario
   │ IDX=0    │    │ IDX=1    │    │ IDX=N    │   chosen at runtime
   └────┬─────┘    └────┬─────┘    └────┬─────┘
        │  HTTPS + SSE  │               │            ┌────────────┐
        ▼               ▼               ▼            │ Prometheus │──▶ Grafana
   ┌─────────────────────────────────────────┐      └──────▲─────┘    :3001
   │        YOUR TARGET PLATFORM             │  /metrics    │ docker_sd
   │  (or the bundled mock server for demo)  │  per worker ─┘
   └─────────────────────────────────────────┘
```

## Why this architecture?

**Locust master + Go workers.** Locust has a great run-control UI and distributed protocol, but Python workers choke long before 10k concurrent SSE connections. boomer speaks Locust's own master/worker wire protocol (ZeroMQ) from Go — so you keep Locust's UI, spawn-rate control and live failure reporting, while the actual traffic generation gets Go's goroutines and connection pooling. The Python master boots with a **no-op locustfile** (`dummy.py`); all real traffic comes from the Go workers.

**Deterministic token sharding, no coordination service.** Every worker reads the same `tokens.json` but keeps only the slice where `index % WORKER_COUNT == WORKER_INDEX` (computed on original file order, before per-worker shuffling). Named compose services (`worker0..worker31`) pin each worker's `WORKER_INDEX`, because plain Compose `--scale` gives replicas no reliable identity. Result: no two worker processes ever drive the same account concurrently.

**Three reporting sinks that can't drift.** Every request outcome is recorded once, through one code path (`pkg/harness/report.go`), into: boomer (the Locust UI's live RPS/failure %), Prometheus (Grafana dashboards), and a per-worker JSONL failure log with body snippets for post-run forensics.

**Ops lessons encoded in config.** `ulimits.nofile: 65536` (open-file limit raised to allow many concurrent connections), Prometheus discovering workers via the Docker API instead of DNS (compose DNS *times out* on non-running service names), a shared image tag so 32 worker services don't each rebuild an identical image, and client timeouts sized above server P95 so slow-but-successful responses don't get counted as failures.

## Quick start (no target platform needed)

Requirements: Docker + Docker Compose, GNU Make, Go 1.26+ (only for the token generator).

```bash
make demo
```

This generates demo tokens, then launches the full stack — Locust master, 2 Go workers running the `solo` scenario, Prometheus, Grafana, and a bundled **mock target server** that speaks the reference API (sessions, SSE question streams, answers). Watch it run:

| Locust UI | http://localhost:8089 |
|---|---|
| Grafana (admin/admin) | http://localhost:3001 |
| Prometheus | http://localhost:9091 |

Tear down with `make down`.

> **About `cmd/`:** the worker entrypoint is where the harness is wired to a specific target, so the version used against the real platform is not part of this repository. The programs in `cmd/` are a self-contained example written for it: a worker that registers the four reference scenarios, a mock server and a dummy token generator. The mock server covers `solo` and `fast` only; `duel` and `tournament` need a real backend.

## Running against a real target

1. `cp .env.example .env` and set `TARGET_URL`, `ORIGIN_URL`, `COOKIE_NAME` / `AUTH_STYLE`.
2. Produce `tokens.json` — a JSON array of `{"access_token": "..."}` objects, one per simulated user. This step is inherently platform-specific: script your login endpoint, mint JWTs with your signing key, or seed test users. (`make tokens` only makes dummy tokens for the mock server.)
3. Pick or write a scenario (see below), then:

```bash
# spike profile: 1,000 users, 10 workers, 5 minutes, 15s action timeout
make loadtest-spike SCENARIO=fast W=10 USERS=1000 SPAWN_RATE=50 DURATION=5m

# stress profile: 10,000 users, 35s action timeout
make loadtest-stress SCENARIO=duel W=10 USERS=10000 SPAWN_RATE=100 DURATION=15m
```

`make start` pre-builds every image **before** starting anything, because the master's `--expect-workers-max-wait` clock starts ticking the moment its container runs — and it exits 1, not gracefully, if workers don't all register in time.

## Implementing your own scenario

A scenario is one Go file of *your platform's flow logic*. The harness handles everything else.

**1. Implement the interface** (`pkg/harness/scenario.go`):

```go
type Scenario interface {
    Name() string              // registry key, selected via SCENARIO env
    Init(rt *harness.Runtime) error  // once per worker, before load starts
    RunUser()                  // one virtual user's full flow; called
}                              // repeatedly & concurrently by boomer
```

A minimal scenario:

```go
package myflow

import (
    "loadharness/pkg/harness"
    "loadharness/pkg/metrics"
)

type Scenario struct{ rt *harness.Runtime }

func New() *Scenario                          { return &Scenario{} }
func (s *Scenario) Name() string              { return "myflow" }
func (s *Scenario) Init(rt *harness.Runtime) error { s.rt = rt; return nil }

func (s *Scenario) RunUser() {
    rt := s.rt
    token := rt.Tokens.Get()        // exclusive checkout — no two concurrent
    defer rt.Tokens.Put(token)      // users ever share an account

    client, sseClient := rt.Clients(token)  // pooled per-user HTTP clients

    // A fully instrumented call: boomer + Prometheus + JSONL in one line.
    req := rt.NewRequest(nil, "POST", rt.Cfg.BaseURL+"/api/v1/things", nil, token, nil)
    resp, _, _, ok := rt.Do(client, req, "create_thing")
    if !ok { return }               // failure already recorded everywhere
    resp.Body.Close()

    // SSE: connect (instrumented), then react to events.
    stream, ok := rt.ConnectSSE(nil, sseClient, rt.Cfg.BaseURL+"/api/v1/things/stream", token, "thing_stream")
    if !ok { return }
    defer stream.Body.Close()
    harness.ReadSSE(stream.Body, func(event, data string) bool {
        // ... react to your platform's events ...
        return event != "done"      // false = stop reading
    })
    metrics.RecordFunnelEvent(s.Name(), "match_completed")
}
```

**2. Register it** in `cmd/worker/main.go`:

```go
harness.Register(myflow.New())
```

**3. Run it:** `make start SCENARIO=myflow W=4 USERS=500`

The harness toolbox available inside a scenario:

| Helper | What it gives you |
|---|---|
| `rt.Tokens.Get() / .Put()` | exclusive token checkout from this worker's shard |
| `rt.Clients(token)` | cached per-user client pair (normal + long-lived SSE), shared pooled transport |
| `rt.NewRequest(...)` | request with browser-like headers + auth (cookie/bearer/both) applied |
| `rt.Do(client, req, action)` | timed, fully instrumented request; failures recorded in all three sinks |
| `rt.DoRetry(ctx, ...)` | `Do` + exponential backoff on transport errors and 401/429/502/503, plus `MAX_RPS` rate limiting |
| `rt.ConnectSSE(...)` / `harness.ReadSSE(...)` | instrumented SSE connect + dependency-free `event:`/`data:` parsing |
| `rt.ThinkTime()` | random human-like delay in `[MIN_THINK_TIME, MAX_THINK_TIME]` |
| `rt.ValidateTokens(path)` / `rt.PrewarmAuth(path)` | purge dead tokens / warm the target's auth cache before the run |
| `metrics.NewFlowTracer(...)` | structured per-flow tracing (`FLOW_SUMMARY` logs + outcome counters) |

## The reference scenarios

These four are based on the real flows this stack was built against, with platform-specific names generalized — kept as documented examples of increasingly hairy realtime patterns:

| Scenario | Pattern it demonstrates |
|---|---|
| `solo` | simplest: start session → SSE stream → answer questions; finite job pool (each user plays every category once) |
| `fast` | matchmaking queue: join → wait on SSE for `matched` → play; exclusive tokens prevent self-matching |
| `duel` | the hard one: **multi-user coordination**. Hosts publish lobby invite tokens onto an in-process channel; joiner slots consume them 1:1, so N simulated users land in the *same* lobby with no external coordinator. Includes lobby-fill give-up timers (`POST /leave`, like a real bored user), stream handoff (lobby stream → session stream), and reconnect logic |
| `tournament` | mixed populations (70% solo queue / 30% duo parties) + pre-game ban/pick phases driven by SSE role events |

Their endpoint paths follow one particular quiz platform's API — that's the point: they show exactly *what* a scenario is supposed to contain, and nothing else. Copy the closest one and edit the constants at the top. A deeper porting walkthrough lives in [docs/ADAPTING.md](docs/ADAPTING.md).

## Configuration reference

All knobs are environment variables (compose passes them through; the Makefile sets the common ones).

| Variable | Default | Meaning |
|---|---|---|
| `SCENARIO` | `solo` | which registered scenario workers run |
| `TARGET_URL` | `http://localhost:8080` | target API root |
| `ORIGIN_URL` | = `TARGET_URL` | Origin/Referer header pair |
| `AUTH_STYLE` | `cookie` | `cookie` \| `bearer` \| `both` |
| `COOKIE_NAME` | `auth-token` | auth cookie name |
| `TOKENS_FILE` | `tokens.json` | token pool path |
| `WORKER_INDEX` / `WORKER_COUNT` | `0` / `1` | token-shard identity (set by compose / Makefile) |
| `MIN_THINK_TIME` / `MAX_THINK_TIME` | `3` / `8` | human think-time bounds (seconds) |
| `ACTION_TIMEOUT_SECONDS` | `20` | client timeout for non-SSE calls — keep above server P95 |
| `SSE_TIMEOUT_MINUTES` | `15` | client timeout for SSE streams |
| `MAX_RPS` | `0` (off) | per-worker rate cap (DoRetry calls) |
| `MAX_RETRIES` | `3` | retries for transient 401/429/502/503 |
| `VALIDATE_TOKENS` / `VALIDATE_PATH` | `true` / scenario-set | purge dead tokens at startup |
| `PREWARM_AUTH` / `PREWARM_PATH` | `true` / scenario-set | warm target auth cache at startup |
| `BROWSER_HEADERS` | `true` | send Sec-Fetch-*/Sec-Ch-Ua mimicry headers |
| `USER_AGENT` / `ACCEPT_LANGUAGE` | Chrome UA / `en-US,en;q=0.9` | request identity headers |
| `LOBBY_START_STRATEGY` | `immediate` | duel: `immediate` \| `max` \| `random` lobby size |
| `MAX_PARTICIPANTS` | `100` | duel: lobby size ceiling |
| `LOBBY_FILL_TIMEOUT_SECONDS` | `45` | duel: host give-up timer |
| `USERS` / `SPAWN_RATE` / `DURATION` | `1000` / `50` / `10m` | Locust run parameters |
| `EXPECTED_WORKERS` / `EXPECT_WORKERS_MAX_WAIT` | `1` / `120` | master worker-registration gate |
| `DOCKER_GID` | detected by the Makefile, else `0` | group owning `/var/run/docker.sock`; set it yourself if you run `docker compose` directly on Linux |
| `FAILURE_LOG_PATH` | `/app/logs/failures-worker<N>.jsonl` | JSONL failure log |
| `LOG_LEVEL` | `debug` (`info` in compose) | zap log level |

## Observability

Each worker exposes Prometheus metrics on `:9090` (`loadtest_http_requests_total`, `loadtest_http_request_duration_seconds`, `loadtest_sse_connect_duration_seconds`, `loadtest_matchmaking_wait_duration_seconds`, funnel counters, flow outcomes). Prometheus discovers workers through the Docker socket (`docker_sd_configs`) — only containers that actually exist, no DNS timeouts. Grafana auto-provisions two dashboards: a RED-metrics load-test dashboard, and an example server-side dashboard to adapt to your own backend's metrics.

The JSONL failure logs land in `./logs/failures-worker<N>.jsonl` (one file per worker, no collisions) with timestamp, action, status, latency and a 500-byte body snippet — grep-able evidence when a run goes sideways.

Note for short smoke runs: `context deadline exceeded` failures on `sse_connect`/`duel_connect` right at the end of a run are in-flight connects being cut off by the test duration expiring, not a real defect.

## Repository layout

```
cmd/worker/        single worker binary (scenario registry + SCENARIO env)
cmd/mockserver/    demo target server (solo + fast API surface)
cmd/gentokens/     demo token generator
pkg/harness/       the generic core: config, tokens/sharding, clients,
                   instrumented Do/DoRetry, SSE, faillog, scenario registry
pkg/metrics/       Prometheus metrics + FlowTracer
scenarios/         solo, fast, duel, tournament — reference platform flows
monitoring/        Prometheus config + provisioned Grafana dashboards
docker-compose.yml master, 32 pinned-index workers, monitoring, demo profile
Makefile           run profiles (demo / spike / stress), pure-Make worker list
```

## License

MIT — see [LICENSE](LICENSE).
