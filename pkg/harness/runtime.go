package harness

import (
	"context"
	"math/rand"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

// Runtime bundles everything a scenario needs at run time: config, logger,
// the sharded token pool, per-user HTTP clients, and the optional rate
// limiter. One Runtime exists per worker process.
type Runtime struct {
	Cfg    Config
	Log    *zap.Logger
	Tokens *TokenPool

	clientMu   sync.Mutex
	clients    map[string]*http.Client
	sseClients map[string]*http.Client

	// transport is reused across every simulated user's http.Client so
	// connections to the target host actually get pooled at load-test scale.
	// Go's http.DefaultTransport (MaxIdleConnsPerHost=2) would otherwise
	// force constant TCP/TLS re-handshaking once concurrency goes past a
	// couple of connections. Only the cookie jar is per-user state, so
	// sharing one Transport across many Clients is safe.
	transport *http.Transport

	limiter chan struct{}
}

// NewRuntime builds a Runtime from the environment and starts the rate
// limiter when MAX_RPS > 0.
func NewRuntime(scenario string) *Runtime {
	rt := &Runtime{
		Cfg:        LoadConfig(scenario),
		Log:        newLogger(),
		clients:    make(map[string]*http.Client),
		sseClients: make(map[string]*http.Client),
		transport: &http.Transport{
			MaxIdleConns:        5000,
			MaxIdleConnsPerHost: 5000,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	rt.initRateLimiter()
	return rt
}

func newLogger() *zap.Logger {
	config := zap.NewDevelopmentConfig()
	if strings.ToLower(GetEnv("LOG_LEVEL", "debug")) == "info" {
		config.Level = zap.NewAtomicLevelAt(zap.InfoLevel)
	}
	logger, err := config.Build()
	if err != nil {
		panic(err)
	}
	zap.ReplaceGlobals(logger)
	return logger
}

// Clients returns the (normal, SSE) HTTP client pair for one token, creating
// and caching them on first use. The normal client uses ActionTimeout(); the
// SSE client uses SSETimeout() because streams stay open for entire sessions.
func (rt *Runtime) Clients(token string) (*http.Client, *http.Client) {
	rt.clientMu.Lock()
	defer rt.clientMu.Unlock()

	if c, ok := rt.clients[token]; ok {
		return c, rt.sseClients[token]
	}

	jar, _ := cookiejar.New(nil)
	if apiURL, err := url.Parse(rt.Cfg.BaseURL); err == nil {
		jar.SetCookies(apiURL, []*http.Cookie{{
			Name:  rt.Cfg.CookieName,
			Value: token,
			Path:  "/",
		}})
	}

	normal := &http.Client{Timeout: ActionTimeout(), Jar: jar, Transport: rt.transport}
	sse := &http.Client{Timeout: SSETimeout(), Jar: jar, Transport: rt.transport}

	rt.clients[token] = normal
	rt.sseClients[token] = sse
	return normal, sse
}

// SetStandardHeaders applies the configured browser-like header set and the
// auth token (as cookie, bearer, or both per AUTH_STYLE) to a request.
func (rt *Runtime) SetStandardHeaders(req *http.Request, token string) {
	req.Header.Set("User-Agent", rt.Cfg.UserAgent)
	req.Header.Set("Origin", rt.Cfg.OriginURL)
	req.Header.Set("Referer", rt.Cfg.OriginURL+"/")
	req.Header.Set("Accept-Language", rt.Cfg.AcceptLanguage)
	if rt.Cfg.BrowserHeaders {
		req.Header.Set("Sec-Fetch-Site", "same-site")
		req.Header.Set("Sec-Fetch-Mode", "cors")
		req.Header.Set("Sec-Fetch-Dest", "empty")
		req.Header.Set("Sec-Ch-Ua", `"Not-A.Brand";v="24", "Chromium";v="146"`)
		req.Header.Set("Sec-Ch-Ua-Mobile", "?0")
		req.Header.Set("Sec-Ch-Ua-Platform", `"Windows"`)
	}
	if rt.Cfg.AuthStyle == "cookie" || rt.Cfg.AuthStyle == "both" {
		req.Header.Set("Cookie", rt.Cfg.CookieName+"="+token)
	}
	if rt.Cfg.AuthStyle == "bearer" || rt.Cfg.AuthStyle == "both" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
}

// ThinkTime returns a random simulated-human delay in
// [MinThinkTime, MaxThinkTime] seconds.
func (rt *Runtime) ThinkTime() time.Duration {
	min, max := rt.Cfg.MinThinkTime, rt.Cfg.MaxThinkTime
	if max < min {
		max = min
	}
	return time.Duration(rand.Intn(max-min+1)+min) * time.Second
}

// TokenLabel returns a short fingerprint for logging. The FIRST characters
// of every JWT are identical (base64 of the shared {"alg":...} header), so
// logging token[:8] makes every user look the same. The tail of the token
// (payload + signature) actually differs per user, so we log that instead.
func TokenLabel(token string) string {
	if len(token) <= 8 {
		return token
	}
	return "..." + token[len(token)-8:]
}

// --- Rate limiter (token bucket, refilled at MaxRPS per second) ---

func (rt *Runtime) initRateLimiter() {
	if rt.Cfg.MaxRPS <= 0 {
		return
	}
	rt.limiter = make(chan struct{}, rt.Cfg.MaxRPS)
	go func() {
		interval := time.Second / time.Duration(rt.Cfg.MaxRPS)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range ticker.C {
			select {
			case rt.limiter <- struct{}{}:
			default: // bucket full, skip
			}
		}
	}()
}

// WaitForRateLimit blocks until a rate-limit slot is available or ctx is
// done. No-op when MAX_RPS is unset.
func (rt *Runtime) WaitForRateLimit(ctx context.Context) {
	if rt.limiter == nil {
		return
	}
	select {
	case <-rt.limiter:
	case <-ctx.Done():
	}
}
