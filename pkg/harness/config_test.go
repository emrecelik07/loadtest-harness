package harness

import (
	"slices"
	"strconv"
	"testing"
)

func setWorker(t *testing.T, index, count int) {
	t.Helper()
	t.Setenv("WORKER_INDEX", strconv.Itoa(index))
	t.Setenv("WORKER_COUNT", strconv.Itoa(count))
}

// The property the whole design rests on: across all workers, every token is
// used by exactly one of them.
func TestShardTokensAssignsEachTokenToOneWorker(t *testing.T) {
	tokens := make([]string, 10)
	for i := range tokens {
		tokens[i] = "token-" + strconv.Itoa(i)
	}

	for _, count := range []int{1, 2, 3, 10, 12} {
		owners := map[string]int{}
		for index := range count {
			setWorker(t, index, count)
			for _, token := range ShardTokens(tokens) {
				owners[token]++
			}
		}
		for _, token := range tokens {
			if owners[token] != 1 {
				t.Errorf("%d workers: %s assigned to %d workers, want 1", count, token, owners[token])
			}
		}
	}
}

func TestShardTokensKeepsFileOrder(t *testing.T) {
	setWorker(t, 1, 3)
	got := ShardTokens([]string{"a", "b", "c", "d", "e", "f", "g", "h"})
	if want := []string{"b", "e", "h"}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestShardTokensEmptyWhenMoreWorkersThanTokens(t *testing.T) {
	setWorker(t, 2, 3)
	if got := ShardTokens([]string{"a", "b"}); len(got) != 0 {
		t.Errorf("got %v, want no tokens", got)
	}
}
