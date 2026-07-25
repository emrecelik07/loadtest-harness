// Package harness is the platform-independent core of the load-test stack:
// configuration, token pooling and sharding, per-user HTTP client pooling,
// instrumented request execution (boomer + Prometheus + JSONL failure log in
// one call), SSE stream parsing, and the scenario registry that the single
// worker binary runs. Scenarios (see the scenarios/ directory) contain ONLY
// target-platform-specific flow logic and build on top of this package.
package harness

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// GetEnv returns the value of an environment variable, or fallback when the
// variable is unset OR empty. Empty counts as unset on purpose: Docker
// Compose passes `VAR: ${VAR}` entries through as empty strings when the
// host doesn't define them, and an empty TARGET_URL should mean "use the
// default", not "target the empty string".
func GetEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists && value != "" {
		return value
	}
	return fallback
}

// GetEnvInt returns an integer environment variable, or fallback when unset
// or unparseable.
func GetEnvInt(key string, fallback int) int {
	if value, err := strconv.Atoi(GetEnv(key, "")); err == nil {
		return value
	}
	return fallback
}

// GetEnvBool returns a boolean environment variable ("true"/"false", "1"/"0",
// "yes"/"no", "on"/"off"), or fallback when unset or unrecognized.
func GetEnvBool(key string, fallback bool) bool {
	switch strings.ToLower(GetEnv(key, "")) {
	case "true", "1", "yes", "on":
		return true
	case "false", "0", "no", "off":
		return false
	}
	return fallback
}

// Config holds the generic, platform-independent knobs every scenario shares.
// Endpoint paths and payload shapes deliberately do NOT live here — they are
// scenario code (see scenarios/*). Everything here is driven by environment
// variables so the same worker image can target any deployment.
type Config struct {
	// Scenario is the registered scenario name this worker runs (SCENARIO env).
	Scenario string
	// BaseURL is the target API root, e.g. https://api.example.com (TARGET_URL).
	BaseURL string
	// OriginURL is sent as the Origin/Referer header pair (ORIGIN_URL,
	// defaults to BaseURL) so CORS-checking backends see a familiar origin.
	OriginURL string
	// CookieName is the auth cookie the target expects (COOKIE_NAME).
	CookieName string
	// AuthStyle selects how tokens are attached: "cookie", "bearer", or
	// "both" (AUTH_STYLE, default "cookie").
	AuthStyle string
	// TokensFile is the path to the pre-generated token pool (TOKENS_FILE).
	TokensFile string
	// MinThinkTime/MaxThinkTime bound the simulated human delay, in seconds,
	// before answering a question (MIN_THINK_TIME / MAX_THINK_TIME).
	MinThinkTime int
	MaxThinkTime int
	// UserAgent is sent on every request (USER_AGENT). The default mimics a
	// current desktop Chrome so WAFs/bot-filters treat traffic as browser-like.
	UserAgent string
	// AcceptLanguage is sent on every request (ACCEPT_LANGUAGE).
	AcceptLanguage string
	// BrowserHeaders adds Sec-Fetch-*/Sec-Ch-Ua browser-mimicry headers
	// (BROWSER_HEADERS, default true). Disable for plain API targets.
	BrowserHeaders bool
	// MaxRPS caps request rate per worker process via a token bucket
	// (MAX_RPS, 0 = unlimited). Only enforced on DoRetry calls.
	MaxRPS int
	// MaxRetries is how many times DoRetry retries transient 401/429/5xx
	// responses and transport errors (MAX_RETRIES).
	MaxRetries int
}

// LoadConfig reads the generic configuration from the environment.
func LoadConfig(scenario string) Config {
	base := GetEnv("TARGET_URL", "http://localhost:8080")
	return Config{
		Scenario:       scenario,
		BaseURL:        base,
		OriginURL:      GetEnv("ORIGIN_URL", base),
		CookieName:     GetEnv("COOKIE_NAME", "auth-token"),
		AuthStyle:      strings.ToLower(GetEnv("AUTH_STYLE", "cookie")),
		TokensFile:     GetEnv("TOKENS_FILE", "tokens.json"),
		MinThinkTime:   GetEnvInt("MIN_THINK_TIME", 3),
		MaxThinkTime:   GetEnvInt("MAX_THINK_TIME", 8),
		UserAgent:      GetEnv("USER_AGENT", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"),
		AcceptLanguage: GetEnv("ACCEPT_LANGUAGE", "en-US,en;q=0.9"),
		BrowserHeaders: GetEnvBool("BROWSER_HEADERS", true),
		MaxRPS:         GetEnvInt("MAX_RPS", 0),
		MaxRetries:     GetEnvInt("MAX_RETRIES", 3),
	}
}

// ActionTimeout is the shared client timeout for every non-SSE ("normal")
// HTTP call across all scenarios. It's driven by ACTION_TIMEOUT_SECONDS
// (e.g. 15s for a spike-test profile, 35s for stress) instead of a hardcoded
// value, so it can be sized above real server P95 latency per run rather
// than falsely failing requests that are merely slow.
func ActionTimeout() time.Duration {
	return time.Duration(GetEnvInt("ACTION_TIMEOUT_SECONDS", 20)) * time.Second
}

// SSETimeout is the client timeout for SSE streaming connections, which stay
// open for entire game sessions (SSE_TIMEOUT_MINUTES, default 15).
func SSETimeout() time.Duration {
	return time.Duration(GetEnvInt("SSE_TIMEOUT_MINUTES", 15)) * time.Minute
}

// LobbyFillTimeout is how long a lobby host waits for its lobby to reach its
// target participant count before giving up (calling the target's real
// "leave" endpoint, like a real bored user would) and retrying as a fresh
// attempt — instead of occupying a concurrency slot until the outer per-user
// context deadline force-kills it. Default 45s: long enough to give a
// normal-sized lobby a fair shot in steady state, short enough not to waste
// most of a 300s ceiling on a lobby that was never going to fill.
func LobbyFillTimeout() time.Duration {
	return time.Duration(GetEnvInt("LOBBY_FILL_TIMEOUT_SECONDS", 45)) * time.Second
}

// WorkerIndex is this process's 0-based position among WorkerCount total
// worker processes, used to shard the shared token pool. Defaults to 0.
func WorkerIndex() int {
	return GetEnvInt("WORKER_INDEX", 0)
}

// WorkerCount is the total number of worker processes sharing one
// tokens.json file. Defaults to 1 (no sharding, single worker).
func WorkerCount() int {
	count := GetEnvInt("WORKER_COUNT", 1)
	if count < 1 {
		return 1
	}
	return count
}

// ShardTokens returns only the tokens belonging to this worker's shard.
// Must be called on the token list in its original (unshuffled) file order
// — every worker process reads the identical tokens file, so partitioning
// by original index is the only way for two different processes to agree
// on a disjoint split without a coordination service. Each worker is free
// to shuffle its own shard afterwards. Without this, every worker would
// load the full pool independently and two processes could concurrently
// drive the same token as two different simulated users.
func ShardTokens(tokens []string) []string {
	count := WorkerCount()
	if count <= 1 {
		return tokens
	}
	index := WorkerIndex()
	shard := make([]string, 0, len(tokens)/count+1)
	for i, t := range tokens {
		if i%count == index {
			shard = append(shard, t)
		}
	}
	return shard
}
