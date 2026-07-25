package harness

import (
	"net/http"
	"sort"
	"strings"

	"github.com/myzhan/boomer"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"loadharness/pkg/metrics"
)

// Scenario is the ONLY interface a target platform has to implement. All the
// distributed-load machinery (Locust master protocol, token sharding, metrics,
// failure logging, client pooling) lives in this package; a Scenario contains
// nothing but your platform's flow logic — which endpoints to hit, in what
// order, reacting to which SSE events.
type Scenario interface {
	// Name is the registry key, selected at runtime via the SCENARIO env var.
	Name() string
	// Init runs once per worker process, after tokens are loaded and sharded
	// but before load generation starts. Do one-time setup here: fetch shared
	// state from the target, build job pools, kick off async validation.
	// Returning an error aborts the worker.
	Init(rt *Runtime) error
	// RunUser simulates ONE virtual-user flow. Boomer calls it repeatedly and
	// concurrently — once per spawned virtual user slot, again as soon as it
	// returns. Check a token out of rt.Tokens, walk the user through your
	// platform's flow, and return.
	RunUser()
}

var registry = map[string]Scenario{}

// Register adds a scenario to the registry. Call it from your worker main
// (see cmd/worker) before Run.
func Register(s Scenario) {
	registry[s.Name()] = s
}

// ScenarioNames returns the registered scenario names, sorted.
func ScenarioNames() []string {
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Run is the worker entrypoint: it picks the scenario from the SCENARIO env
// var, wires up the runtime (config, logger, tokens), runs the scenario's
// Init, starts the Prometheus /metrics endpoint, and hands the scenario's
// RunUser to boomer, which registers with the Locust master (--master-host)
// and drives concurrency according to the master's user/spawn-rate settings.
func Run() {
	name := GetEnv("SCENARIO", "solo")

	scenario, ok := registry[name]
	if !ok {
		logger := newLogger()
		logger.Fatal("Unknown scenario",
			zap.String("scenario", name),
			zap.String("known", strings.Join(ScenarioNames(), ", ")),
		)
	}

	rt := NewRuntime(name)
	defer rt.Log.Sync()

	rt.InitTokens()
	if err := scenario.Init(rt); err != nil {
		rt.Log.Fatal("Scenario init failed", zap.String("scenario", name), zap.Error(err))
	}

	metrics.PoolSizeGauge.Set(float64(rt.Tokens.Size()))

	// Prometheus metrics endpoint, scraped by the bundled Prometheus via
	// Docker service discovery (see monitoring/prometheus/prometheus.yml).
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		addr := GetEnv("METRICS_ADDR", ":9090")
		rt.Log.Info("Starting Prometheus /metrics endpoint", zap.String("addr", addr))
		if err := http.ListenAndServe(addr, mux); err != nil {
			rt.Log.Fatal("Metrics server failed", zap.Error(err))
		}
	}()

	rt.Log.Info("Starting boomer worker", zap.String("scenario", name))
	boomer.Run(&boomer.Task{
		Name:   name + "_flow",
		Weight: 10,
		Fn:     scenario.RunUser,
	})
}
