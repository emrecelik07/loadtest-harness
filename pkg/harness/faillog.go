package harness

import (
	"encoding/json"
	"os"
	"strconv"
	"sync"
	"time"
)

const maxBodySnippet = 500

var (
	failLogOnce sync.Once
	failLogMu   sync.Mutex
	failLogFile *os.File
)

type failureRecord struct {
	Timestamp   string `json:"ts"`
	WorkerIndex int    `json:"worker_index"`
	Scenario    string `json:"scenario"`
	Method      string `json:"method"`
	Action      string `json:"action"`
	StatusCode  int    `json:"status_code,omitempty"`
	ElapsedMs   int64  `json:"elapsed_ms"`
	Reason      string `json:"reason"`
	Body        string `json:"body_snippet,omitempty"`
}

func failureLogPath() string {
	return GetEnv("FAILURE_LOG_PATH", "/app/logs/failures-worker"+strconv.Itoa(WorkerIndex())+".jsonl")
}

func openFailureLog() {
	path := failureLogPath()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		// A failure to open the log shouldn't crash the load test itself.
		os.Stderr.WriteString("harness: failed to open failure log " + path + ": " + err.Error() + "\n")
		return
	}
	failLogFile = f
}

func truncateBody(body []byte) string {
	if len(body) > maxBodySnippet {
		return string(body[:maxBodySnippet])
	}
	return string(body)
}

// LogFailure appends one JSON line describing a failed request to this
// worker's failure log (default /app/logs/failures-worker<N>.jsonl). It's
// called automatically by Do/DoRetry/ConnectSSE via RecordFailure, so the
// JSONL log can never disagree with what boomer reported to the master.
// statusCode is 0 for transport-level failures (no HTTP response at all).
func LogFailure(scenario, method, action string, statusCode int, elapsedMs int64, reason string, body []byte) {
	failLogOnce.Do(openFailureLog)
	if failLogFile == nil {
		return
	}

	rec := failureRecord{
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		WorkerIndex: WorkerIndex(),
		Scenario:    scenario,
		Method:      method,
		Action:      action,
		StatusCode:  statusCode,
		ElapsedMs:   elapsedMs,
		Reason:      reason,
		Body:        truncateBody(body),
	}

	line, err := json.Marshal(rec)
	if err != nil {
		return
	}
	line = append(line, '\n')

	failLogMu.Lock()
	defer failLogMu.Unlock()
	failLogFile.Write(line)
}
