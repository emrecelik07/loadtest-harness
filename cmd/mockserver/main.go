// Command mockserver is a small in-memory stand-in for a target platform, so
// the full stack can be tried without a real backend. It implements the API
// used by the solo and fast scenarios; duel and tournament are not covered.
//
// It exists to exercise the harness, not to be a realistic backend: any
// non-empty token is accepted, and answers are checked for shape but neither
// scored nor rejected for arriving late.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"loadharness/pkg/harness"
)

const (
	sessionCount       = 6 // solo sessions (quiz categories) on offer
	optionsPerQuestion = 4
	tickInterval       = time.Second
)

type option struct {
	ID int `json:"id"`
}

type question struct {
	ID      int      `json:"id"`
	Options []option `json:"options"`
}

type server struct {
	questions  int
	interval   time.Duration
	cookieName string
	mm         *matchmaker
}

func main() {
	s := &server{
		questions:  max(1, harness.GetEnvInt("MOCK_QUESTIONS", 5)),
		interval:   time.Duration(max(1, harness.GetEnvInt("MOCK_QUESTION_INTERVAL_MS", 3000))) * time.Millisecond,
		cookieName: harness.GetEnv("COOKIE_NAME", "auth-token"),
		mm:         newMatchmaker(),
	}

	addr := harness.GetEnv("MOCK_ADDR", ":8080")
	log.Printf("mock server listening on %s (%d questions, %s each)", addr, s.questions, s.interval)
	srv := &http.Server{Addr: addr, Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

func (s *server) routes() http.Handler {
	mux := http.NewServeMux()

	// Used by the compose healthcheck.
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})

	mux.HandleFunc("GET /api/v1/sessions", s.auth(s.listSessions))
	mux.HandleFunc("POST /api/v1/sessions/{id}/start", s.auth(s.startSession))
	mux.HandleFunc("GET /api/v1/sessions/{id}/stream", s.auth(s.streamSession))
	mux.HandleFunc("POST /api/v1/sessions/{id}/answers", s.auth(s.answerSession))

	mux.HandleFunc("POST /api/v1/duels/matchmaking/join", s.auth(s.joinQueue))
	mux.HandleFunc("GET /api/v1/duels/matchmaking/stream", s.auth(s.streamQueue))
	mux.HandleFunc("GET /api/v1/duels/sessions/{id}/stream", s.auth(s.streamMatch))
	mux.HandleFunc("POST /api/v1/duels/lobbies/{id}/answers", s.auth(s.answerMatch))

	return mux
}

// auth accepts any non-empty token, sent as a cookie or a bearer header, and
// passes it on as the user's identity.
func (s *server) auth(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if c, err := r.Cookie(s.cookieName); err == nil && c.Value != "" {
			token = c.Value
		}
		if token == "" {
			writeError(w, http.StatusUnauthorized, "missing token")
			return
		}
		next(w, r, token)
	}
}

// --- solo sessions ---

func (s *server) listSessions(w http.ResponseWriter, _ *http.Request, _ string) {
	type session struct {
		ID          int  `json:"id"`
		IsCompleted bool `json:"is_completed"`
	}
	sessions := make([]session, sessionCount)
	for i := range sessions {
		sessions[i].ID = i + 1
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessions": sessions})
}

func (s *server) startSession(w http.ResponseWriter, r *http.Request, _ string) {
	if id, ok := sessionID(w, r); ok {
		writeJSON(w, http.StatusOK, map[string]any{"session_id": id, "status": "STARTED"})
	}
}

func (s *server) streamSession(w http.ResponseWriter, r *http.Request, _ string) {
	if _, ok := sessionID(w, r); !ok {
		return
	}
	s.playQuestions(r, openStream(w), time.Now())
}

func (s *server) answerSession(w http.ResponseWriter, r *http.Request, _ string) {
	if _, ok := sessionID(w, r); ok {
		s.acceptAnswer(w, r)
	}
}

func sessionID(w http.ResponseWriter, r *http.Request) (int, bool) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 || id > sessionCount {
		writeError(w, http.StatusNotFound, "unknown session")
		return 0, false
	}
	return id, true
}

// --- shared game logic ---

// playQuestions streams one game: the current question is repeated on every
// tick until its interval is over, and game_finished follows the last one.
// The position is derived from start, so a client that reconnects resumes at
// the right question.
func (s *server) playQuestions(r *http.Request, out *stream, start time.Time) {
	for {
		elapsed := time.Since(start)
		index := int(elapsed / s.interval)
		if index >= s.questions {
			out.send("game_finished", map[string]any{"status": "FINISHED"})
			return
		}

		remaining := time.Duration(index+1)*s.interval - elapsed
		if !out.send("question_timer_tick", map[string]any{
			"question":     makeQuestion(index + 1),
			"remaining_ms": remaining.Milliseconds(),
		}) {
			return
		}

		select {
		case <-r.Context().Done():
			return
		case <-time.After(min(tickInterval, remaining)):
		}
	}
}

func makeQuestion(id int) question {
	q := question{ID: id, Options: make([]option, optionsPerQuestion)}
	for i := range q.Options {
		q.Options[i].ID = id*10 + i
	}
	return q
}

func (s *server) acceptAnswer(w http.ResponseWriter, r *http.Request) {
	var answer struct {
		QuestionID int `json:"question_id"`
		OptionID   int `json:"option_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&answer); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	validQuestion := answer.QuestionID >= 1 && answer.QuestionID <= s.questions
	validOption := answer.OptionID/10 == answer.QuestionID && answer.OptionID%10 < optionsPerQuestion
	if !validQuestion || !validOption {
		writeError(w, http.StatusUnprocessableEntity, "unknown question or option")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"accepted": true})
}

// --- HTTP helpers ---

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// stream writes Server-Sent Events, flushing after each one.
type stream struct {
	w  http.ResponseWriter
	rc *http.ResponseController
}

func openStream(w http.ResponseWriter) *stream {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	out := &stream{w: w, rc: http.NewResponseController(w)}
	out.rc.Flush()
	return out
}

// send reports false once the client is gone.
func (s *stream) send(event string, payload any) bool {
	data, err := json.Marshal(payload)
	if err != nil {
		return false
	}
	if _, err := fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", event, data); err != nil {
		return false
	}
	return s.rc.Flush() == nil
}
