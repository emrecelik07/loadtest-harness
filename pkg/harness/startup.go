package harness

import (
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// ValidateTokens checks every token in this worker's shard against a
// lightweight authenticated endpoint (checkPath, e.g. "/api/v1/me/games")
// and purges the ones the server rejects, BEFORE the run starts — so dead
// pre-generated tokens don't inflate the failure count and masquerade as a
// load problem. Controlled by VALIDATE_TOKENS (default true when a scenario
// calls this). Fatal if no token survives.
func (rt *Runtime) ValidateTokens(checkPath string) {
	if !GetEnvBool("VALIDATE_TOKENS", true) {
		rt.Log.Info("Token validation skipped (VALIDATE_TOKENS=false)")
		return
	}

	tokens := rt.Tokens.All()
	rt.Log.Info("Validating tokens...", zap.Int("total", len(tokens)))

	type result struct {
		token string
		valid bool
	}

	workers := 20
	tokenCh := make(chan string, len(tokens))
	resultCh := make(chan result, len(tokens))
	for _, t := range tokens {
		tokenCh <- t
	}
	close(tokenCh)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := &http.Client{Timeout: 10 * time.Second}
			for token := range tokenCh {
				req := rt.NewRequest(nil, "GET", rt.Cfg.BaseURL+checkPath, nil, token, nil)
				resp, err := client.Do(req)
				if err != nil {
					resultCh <- result{token: token, valid: false}
					continue
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				resultCh <- result{token: token, valid: resp.StatusCode < 400}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(resultCh)
	}()

	var validTokens []string
	purged := 0
	for r := range resultCh {
		if r.valid {
			validTokens = append(validTokens, r.token)
		} else {
			purged++
		}
	}

	if len(validTokens) == 0 {
		rt.Log.Fatal("No valid tokens found — the server rejected every token in this shard")
	}

	rt.Tokens = NewTokenPool(validTokens)
	rt.Log.Info("Token validation complete",
		zap.Int("valid", len(validTokens)),
		zap.Int("purged", purged),
		zap.String("purge_rate", fmt.Sprintf("%.1f%%", float64(purged)/float64(purged+len(validTokens))*100)),
	)
}

// PrewarmAuth sends one lightweight authenticated request per token
// (warmPath, e.g. "/api/v1/categories") to warm the backend's per-user auth
// cache before the run — so the first REAL request from each simulated user
// isn't penalized by cold-cache latency that would otherwise look like a
// load problem. Controlled by PREWARM_AUTH (default true when a scenario
// calls this). Runs once per worker process over its own shard only.
func (rt *Runtime) PrewarmAuth(warmPath string) {
	if !GetEnvBool("PREWARM_AUTH", true) {
		rt.Log.Info("Auth pre-warm skipped (PREWARM_AUTH=false)")
		return
	}

	tokens := rt.Tokens.All()
	rt.Log.Info("Warming auth cache...", zap.Int("total_tokens", len(tokens)))

	workers := 50
	tokenCh := make(chan string, len(tokens))
	for _, t := range tokens {
		tokenCh <- t
	}
	close(tokenCh)

	var wg sync.WaitGroup
	var warmed, failed atomic.Int32
	startTime := time.Now()

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			client := &http.Client{Timeout: 30 * time.Second}
			for token := range tokenCh {
				req := rt.NewRequest(nil, "GET", rt.Cfg.BaseURL+warmPath, nil, token, nil)
				resp, err := client.Do(req)
				if err != nil {
					failed.Add(1)
					rt.Log.Debug("Pre-warm request error", zap.Error(err), zap.String("token", TokenLabel(token)))
					continue
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()

				if resp.StatusCode < 400 {
					warmed.Add(1)
				} else {
					failed.Add(1)
					rt.Log.Debug("Pre-warm request rejected", zap.Int("status", resp.StatusCode), zap.String("token", TokenLabel(token)))
				}
			}
		}()
	}

	wg.Wait()
	elapsed := time.Since(startTime)
	rt.Log.Info("Auth cache pre-warm complete",
		zap.Int32("warmed", warmed.Load()),
		zap.Int32("failed", failed.Load()),
		zap.Duration("elapsed", elapsed),
		zap.String("rate", fmt.Sprintf("%.0f tokens/sec", float64(warmed.Load())/elapsed.Seconds())),
	)
}
