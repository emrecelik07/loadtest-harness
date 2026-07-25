package harness

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/myzhan/boomer"

	"loadharness/pkg/metrics"
)

// ConnectSSE opens a Server-Sent-Events stream and records the connection
// attempt (time-to-first-byte) under the given action name in all three
// sinks. On success the caller owns the response body; read it with ReadSSE
// and close it when done.
func (rt *Runtime) ConnectSSE(ctx context.Context, client *http.Client, streamURL, token, action string) (*http.Response, bool) {
	req := rt.NewRequest(ctx, "GET", streamURL, nil, token, map[string]string{"Accept": "text/event-stream"})

	start := time.Now()
	resp, err := client.Do(req)
	elapsedMs := time.Since(start).Milliseconds()

	if err != nil {
		boomer.RecordFailure("GET", action, elapsedMs, err.Error())
		metrics.RecordSSEConnect(action, "error", float64(elapsedMs)/1000.0)
		LogFailure(rt.Cfg.Scenario, "GET", action, 0, elapsedMs, err.Error(), nil)
		return nil, false
	}
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		boomer.RecordFailure("GET", action, elapsedMs, strconv.Itoa(resp.StatusCode))
		metrics.RecordSSEConnect(action, strconv.Itoa(resp.StatusCode), float64(elapsedMs)/1000.0)
		LogFailure(rt.Cfg.Scenario, "GET", action, resp.StatusCode, elapsedMs, strconv.Itoa(resp.StatusCode), body)
		return nil, false
	}

	boomer.RecordSuccess("GET", action, elapsedMs, 0)
	metrics.RecordSSEConnect(action, strconv.Itoa(resp.StatusCode), float64(elapsedMs)/1000.0)
	return resp, true
}

// ReadSSE parses an SSE stream line by line ("event: ..." / "data: ..."
// frames) and invokes handler once per data line with the current event
// name. The handler returns false to stop reading (ReadSSE then returns
// nil); a non-nil return is the underlying read error (io.EOF included),
// which usually means the server closed the stream.
//
// Hand-rolled on purpose: SSE is a trivially simple line protocol, and at
// thousands of concurrent streams per worker a dependency-free bufio loop
// is easier to reason about (and profile) than an event-source library.
func ReadSSE(body io.Reader, handler func(event, data string) bool) error {
	reader := bufio.NewReader(body)
	var currentEvent string
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "event: ") {
			currentEvent = strings.TrimPrefix(line, "event: ")
		} else if strings.HasPrefix(line, "data: ") {
			if !handler(currentEvent, strings.TrimPrefix(line, "data: ")) {
				return nil
			}
		}
	}
}

// IsBenignStreamError reports whether an SSE read error is a normal
// server-side close (EOF, idle timeout, HTTP/2 internal error on shutdown)
// rather than something worth logging at error level.
func IsBenignStreamError(err error) bool {
	if err == io.EOF {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "INTERNAL_ERROR") || strings.Contains(msg, "stream error")
}
