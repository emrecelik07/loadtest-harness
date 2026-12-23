# ---------------------------------------------------------------------------
# Run configuration (override on the command line: make start W=10 USERS=5000)
# ---------------------------------------------------------------------------

# Which scenario every worker runs (solo | fast | duel | tournament | yours).
SCENARIO ?= solo

# Worker count (named worker0..worker31 services, see docker-compose.yml).
# Rule of thumb: tokens / W ≈ simulated users per worker. e.g. 9,999 tokens /
# 10 workers ≈ 1,000 per worker — a clean fit for a 10,000-user run.
W ?= 1

# Per-worker rate limiter, requests/sec (0 = unlimited; DoRetry calls only).
RPS ?= 0

# Retry count for transient 401/429/5xx responses.
RETRIES ?= 3

# Validate tokens against the target at startup (true/false).
VALIDATE ?= false

# Warm the target's per-user auth cache at startup (true/false).
PREWARM ?= true

# Send browser-mimicry Sec-Fetch-*/Sec-Ch-Ua headers (true/false).
BROWSER ?= true

# Lobby settings (duel scenario).
STRATEGY ?= random
PARTICIPANTS ?= 100

# How long a duel-scenario host waits for its lobby to fill before giving up
# (calling the real /leave endpoint) and retrying as a fresh attempt — see
# pkg/harness/config.go LobbyFillTimeout(). Discovered on a live run where
# STRATEGY=random + high PARTICIPANTS left most lobbies unfillable and RPS
# collapsed; without this, the only escape was the 300s per-user ceiling.
LOBBY_FILL_TIMEOUT_SECONDS ?= 45

# Locust master --autostart run parameters (-u/-r/-t + --expect-workers=W).
USERS ?= 1000
SPAWN_RATE ?= 50
DURATION ?= 10m

# Client timeout for every normal (non-SSE) request — see
# pkg/harness/config.go ActionTimeout(). Keep it ABOVE your real server's
# P95 latency (15s suggested for spike runs, 35s for stress; see the
# loadtest-spike / loadtest-stress targets) or slow-but-successful responses
# get falsely reported as failures.
ACTION_TIMEOUT_SECONDS ?= 20

export SCENARIO
export LOBBY_START_STRATEGY=$(STRATEGY)
export MAX_PARTICIPANTS=$(PARTICIPANTS)
export MAX_RPS=$(RPS)
export MAX_RETRIES=$(RETRIES)
export VALIDATE_TOKENS=$(VALIDATE)
export PREWARM_AUTH=$(PREWARM)
export BROWSER_HEADERS=$(BROWSER)
export ACTION_TIMEOUT_SECONDS
export LOBBY_FILL_TIMEOUT_SECONDS
export WORKER_COUNT=$(W)
export EXPECTED_WORKERS=$(W)
export USERS
export SPAWN_RATE
export DURATION

# TARGET_URL / COMPOSE_PROFILES are normally supplied by .env (compose reads
# it directly). Export them to child processes ONLY when explicitly given as
# make variables (e.g. by the demo target below) — unconditionally exporting
# them when undefined would push EMPTY values into docker compose's
# environment, which would override the values in .env.
ifdef TARGET_URL
export TARGET_URL
endif
ifdef COMPOSE_PROFILES
export COMPOSE_PROFILES
endif

# Group ID owning the Docker socket, which Prometheus needs to discover the
# workers (see docker-compose.yml). Left unset where the socket or GNU stat
# is missing (Windows, macOS); compose then falls back to 0. The wildcard
# check keeps make from starting a shell at all on Windows.
ifndef DOCKER_GID
DOCKER_GID := $(if $(wildcard /var/run/docker.sock),$(shell stat -Lc %g /var/run/docker.sock 2>/dev/null))
endif
ifneq ($(DOCKER_GID),)
export DOCKER_GID
endif

# ---------------------------------------------------------------------------
# Worker service list
# ---------------------------------------------------------------------------
# Service names of the first W workers (worker0..worker$(W)-1). Explicit
# named services are used instead of `--scale worker=N`: plain (non-Swarm)
# Compose gives scaled replicas no reliable unique identity to shard tokens
# by — named services guarantee each worker a fixed WORKER_INDEX (see
# pkg/harness/config.go ShardTokens).
#
# Computed with pure GNU Make functions (no shell dependency at all). An
# earlier version used a POSIX while-loop inside $(shell); when make
# resolved SHELL to something non-POSIX (e.g. a Windows/Chocolatey setup) it
# silently evaluated to the EMPTY STRING — zero worker containers were ever
# created while the master kept waiting for W of them and exited 1 at
# --expect-workers-max-wait. wordlist/addprefix run inside make itself,
# fully independent of SHELL.
ALL_WORKER_INDICES := 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31
WORKER_SERVICES := $(addprefix worker,$(wordlist 1,$(W),$(ALL_WORKER_INDICES)))

ifneq ($(words $(WORKER_SERVICES)),$(W))
$(error W=$(W) exceeds the 32 pre-declared worker services in docker-compose.yml (worker0..worker31))
endif

NON_WORKER_SERVICES = master prometheus grafana

# Extra services to build/run alongside the stack (the demo target sets this
# to mockserver).
EXTRA_SERVICES ?=

.PHONY: up down scale logs logsd restart clean start build restart-test restart-metrics loadtest-spike loadtest-stress tokens demo

# Build + start master and monitoring in the background (workers excluded —
# use `make scale W=<N>` for those).
up:
	docker compose up -d --build --remove-orphans $(NON_WORKER_SERVICES)

# Stop everything and remove containers/volumes. --profile "*" includes the
# profile-gated services (mockserver), which a plain `down` leaves running.
down:
	docker compose --profile "*" down --remove-orphans --volumes

# Scale the worker fleet. Usage: make scale W=10
scale:
	docker compose up -d --build --remove-orphans $(WORKER_SERVICES)

# Follow all container logs live.
logs:
	docker compose logs -f

# Last 50 log lines from every worker.
logsd:
	docker compose logs $(WORKER_SERVICES) --tail 50

restart: down up

# Force-remove stale/conflicting containers, then start clean.
clean:
	docker compose --profile "*" down --remove-orphans --volumes 2>/dev/null || true
	docker rm -f prometheus grafana 2>/dev/null || true
	docker compose up -d --build --remove-orphans $(NON_WORKER_SERVICES)

# Full test run: pre-build EVERYTHING (master + first W workers) FIRST, then
# start it all in ONE `up` call. Order matters: the master's
# --expect-workers-max-wait clock starts the moment the master container
# runs. Leaving the worker builds to a later `make scale` step (the old
# behavior) burned the clock before worker images even started building.
start:
	docker compose --profile "*" down --remove-orphans --volumes
	docker compose build master $(EXTRA_SERVICES) $(WORKER_SERVICES)
	docker compose up -d --remove-orphans $(NON_WORKER_SERVICES) $(EXTRA_SERVICES) $(WORKER_SERVICES)

build:
	docker compose build

restart-test:
	docker compose build master $(WORKER_SERVICES)
	docker compose up -d --force-recreate --no-deps master $(WORKER_SERVICES)

restart-metrics:
	docker compose up -d --force-recreate --no-deps prometheus grafana

# Full spike-test run: short 15s action timeout sized for a spike-profile
# P95 of ~6-7s. Usage:
#   make loadtest-spike SCENARIO=duel W=10 USERS=1000 SPAWN_RATE=50 DURATION=5m
loadtest-spike:
	$(MAKE) start SCENARIO=$(SCENARIO) W=$(W) ACTION_TIMEOUT_SECONDS=15 USERS=$(USERS) SPAWN_RATE=$(SPAWN_RATE) DURATION=$(DURATION)

# Full stress-test run: longer 35s action timeout sized for a stress-profile
# P95 of ~15-30s. Usage:
#   make loadtest-stress SCENARIO=duel W=10 USERS=10000 SPAWN_RATE=100 DURATION=15m
loadtest-stress:
	$(MAKE) start SCENARIO=$(SCENARIO) W=$(W) ACTION_TIMEOUT_SECONDS=35 USERS=$(USERS) SPAWN_RATE=$(SPAWN_RATE) DURATION=$(DURATION)

# Generate N demo tokens (accepted by the mock server; for a REAL target,
# produce real credentials instead — see cmd/gentokens). Usage: make tokens N=500
N ?= 200
tokens:
	go run ./cmd/gentokens -n $(N) -out tokens.json

# End-to-end demo against the bundled mock target server: generates demo
# tokens, then runs the full distributed stack (master + 2 workers +
# Prometheus + Grafana + mock server) with the solo scenario for 3 minutes.
#   Locust UI  → http://localhost:8089
#   Grafana    → http://localhost:3001  (admin/admin)
#   Prometheus → http://localhost:9091
# NOTE: everything is passed as make variables (not `VAR=x command` shell
# prefixes) so this works no matter what shell make resolves recipes to —
# on Windows (chocolatey make) recipes run under cmd.exe, which does not
# understand POSIX environment-prefix syntax.
demo: tokens
	$(MAKE) start SCENARIO=solo W=2 USERS=50 SPAWN_RATE=10 DURATION=3m EXTRA_SERVICES=mockserver COMPOSE_PROFILES=demo TARGET_URL=http://mockserver:8080 VALIDATE=false PREWARM=false BROWSER=false