package harness

import (
	"encoding/json"
	"math/rand"
	"os"

	"go.uber.org/zap"
)

// TokenData is one entry in the tokens file: a JSON array of objects with an
// "access_token" field. How you PRODUCE these tokens is platform-specific
// (a login script against your auth endpoint, a JWT factory, a DB seed —
// see cmd/gentokens for the demo generator); how they're consumed is not.
type TokenData struct {
	AccessToken string `json:"access_token"`
}

// TokenPool hands out tokens exclusively: a token checked out with Get is
// not handed to any other virtual-user slot until Put returns it. This
// prevents two concurrent users on the same worker from driving the same
// account (which self-matching game backends reject with 401/409).
type TokenPool struct {
	ch  chan string
	all []string
}

func NewTokenPool(tokens []string) *TokenPool {
	p := &TokenPool{ch: make(chan string, len(tokens)), all: tokens}
	for _, t := range tokens {
		p.ch <- t
	}
	return p
}

// Get checks a token out of the pool, blocking until one is free.
func (p *TokenPool) Get() string { return <-p.ch }

// Put returns a token to the pool.
func (p *TokenPool) Put(t string) { p.ch <- t }

// All returns every token in this worker's shard (checked out or not).
// Use for one-time whole-shard operations like validation and pre-warming.
func (p *TokenPool) All() []string { return p.all }

// Size is the number of tokens in this worker's shard.
func (p *TokenPool) Size() int { return len(p.all) }

// InitTokens reads the tokens file, keeps only this worker's shard (see
// ShardTokens), shuffles it, and fills rt.Tokens. Fatal on any error —
// a worker with no tokens cannot generate load.
func (rt *Runtime) InitTokens() {
	rt.Log.Info("Reading tokens file...", zap.String("file", rt.Cfg.TokensFile))
	fileData, err := os.ReadFile(rt.Cfg.TokensFile)
	if err != nil {
		rt.Log.Fatal("Failed to read tokens file", zap.Error(err))
	}

	var tokens []TokenData
	if err := json.Unmarshal(fileData, &tokens); err != nil {
		rt.Log.Fatal("Failed to parse tokens JSON", zap.Error(err))
	}
	if len(tokens) == 0 {
		rt.Log.Fatal("Tokens file contains no tokens")
	}

	allTokens := make([]string, len(tokens))
	for i, t := range tokens {
		allTokens[i] = t.AccessToken
	}
	shard := ShardTokens(allTokens)
	if len(shard) == 0 {
		rt.Log.Fatal("No tokens assigned to this worker (WORKER_COUNT may exceed the token count)")
	}

	rand.Shuffle(len(shard), func(i, j int) {
		shard[i], shard[j] = shard[j], shard[i]
	})

	rt.Tokens = NewTokenPool(shard)
	rt.Log.Info("Tokens loaded",
		zap.Int("count", len(shard)),
		zap.Int("worker_index", WorkerIndex()),
		zap.Int("worker_count", WorkerCount()),
	)
}
