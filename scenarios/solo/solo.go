// Package solo is a reference scenario: each simulated user works through
// EVERY quiz category once, sequentially (session start → SSE stream →
// answer questions as they arrive), mirroring a real user playing through
// all single-player content.
//
// Like every scenario, this file contains ONLY target-platform specifics:
// endpoint paths, payload shapes, and SSE event names. Point it at your own
// platform by editing the api* constants and the structs below — the
// distributed machinery all lives in pkg/harness.
package solo

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"time"

	"go.uber.org/zap"

	"loadharness/pkg/harness"
	"loadharness/pkg/metrics"
)

// Target-platform API surface used by this scenario.
const (
	apiSessions      = "/api/v1/sessions?status=ACTIVE"
	apiSessionStart  = "/api/v1/sessions/%d/start"
	apiSessionStream = "/api/v1/sessions/%d/stream"
	apiSessionAnswer = "/api/v1/sessions/%d/answers"

	eventQuestionTick = "question_timer_tick"
	eventGameFinished = "game_finished"
)

type sessionsResponse struct {
	Sessions []struct {
		ID          int  `json:"id"`
		IsCompleted bool `json:"is_completed"`
	} `json:"sessions"`
}

type streamData struct {
	Question struct {
		ID      int `json:"id"`
		Options []struct {
			ID int `json:"id"`
		} `json:"options"`
	} `json:"question"`
}

type answerPayload struct {
	QuestionID int `json:"question_id"`
	OptionID   int `json:"option_id"`
}

// userJob represents one simulated user (token) and every session (quiz
// category) that user must solve exactly once in this run.
type userJob struct {
	Token      string
	SessionIDs []int
}

type Scenario struct {
	rt   *harness.Runtime
	jobs chan userJob
}

func New() *Scenario { return &Scenario{} }

func (s *Scenario) Name() string { return "solo" }

// Init fetches the target's active session (category) list once, then builds
// a finite job pool: one job per token, each covering every session.
func (s *Scenario) Init(rt *harness.Runtime) error {
	s.rt = rt

	sessionIDs, err := s.fetchActiveSessions()
	if err != nil {
		return err
	}

	tokens := rt.Tokens.All()
	s.jobs = make(chan userJob, len(tokens))
	for _, token := range tokens {
		// Each user gets their OWN copy of the full session list, shuffled
		// independently, so users don't all hit session 1 → 2 → 3 in lockstep.
		sessions := make([]int, len(sessionIDs))
		copy(sessions, sessionIDs)
		rand.Shuffle(len(sessions), func(i, j int) {
			sessions[i], sessions[j] = sessions[j], sessions[i]
		})
		s.jobs <- userJob{Token: token, SessionIDs: sessions}
	}
	close(s.jobs)

	rt.Log.Info("Job pool built (every user will solve every session)",
		zap.Int("total_users", len(tokens)),
		zap.Int("sessions_per_user", len(sessionIDs)),
	)
	return nil
}

func (s *Scenario) fetchActiveSessions() ([]int, error) {
	rt := s.rt
	setupToken := rt.Tokens.All()[0]
	client, _ := rt.Clients(setupToken)

	reqURL := rt.Cfg.BaseURL + apiSessions
	rt.Log.Info("Fetching active session list...", zap.String("url", reqURL))

	req := rt.NewRequest(nil, "GET", reqURL, nil, setupToken, map[string]string{
		"Accept": "application/json, text/plain, */*",
	})
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetching session list: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("fetching session list: HTTP %d", resp.StatusCode)
	}

	var result sessionsResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("parsing session list: %w", err)
	}

	ids := make([]int, 0, len(result.Sessions))
	for _, session := range result.Sessions {
		ids = append(ids, session.ID)
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("no active sessions found on the target")
	}

	rt.Log.Info("Active sessions added to the pool", zap.Int("total", len(ids)), zap.Ints("ids", ids))
	return ids, nil
}

// RunUser is called repeatedly by boomer for each concurrent virtual user
// slot. Each call claims ONE user job (one token) from the pool and solves
// EVERY session assigned to that token, one at a time, before returning —
// mirroring a real user working through all quiz categories.
func (s *Scenario) RunUser() {
	rt := s.rt

	job, ok := <-s.jobs
	if !ok {
		// Pool exhausted: every available token has already been used for a
		// full run. This does NOT mean the load test is over for other
		// concurrent users, so we must not exit the process here — just make
		// this slot idle. A short sleep avoids a tight busy-loop of boomer
		// calling this function over and over doing nothing.
		rt.Log.Debug("No users left in the pool, this slot is idling.")
		time.Sleep(time.Second)
		return
	}

	metrics.ActiveUsersGauge.Inc()
	defer metrics.ActiveUsersGauge.Dec()
	metrics.RecordFunnelEvent(s.Name(), "join_queue")

	rt.Log.Info("User starting to solve all sessions",
		zap.String("token_id", harness.TokenLabel(job.Token)),
		zap.Int("session_count", len(job.SessionIDs)),
	)

	for _, sessionID := range job.SessionIDs {
		s.solveSession(job.Token, sessionID)
	}

	metrics.UsersCompletedTotal.Inc()
	rt.Log.Info("User completed all sessions", zap.String("token_id", harness.TokenLabel(job.Token)))
}

// solveSession runs the start → SSE stream → answer flow for a single
// session, using the same token throughout. Returns on completion or on any
// unrecoverable error for THIS session only; the caller moves on to the
// user's next session regardless.
func (s *Scenario) solveSession(userToken string, sessionID int) {
	rt := s.rt
	tracer := metrics.NewFlowTracer(s.Name(), "solo", 5)
	defer func() {
		if !tracer.Handled {
			rt.Log.Warn("FLOW_SUMMARY", tracer.Fail(tracer.LastCompletedStep, "Unexpected exit")...)
		}
	}()
	tracer.StepStart("ACQUIRE_TOKEN")
	tracer.StepDone("ACQUIRE_TOKEN")

	client, sseClient := rt.Clients(userToken)

	// --- Step 1: start the session ---
	rt.Log.Info("Starting session", append(tracer.StepStart("START_SESSION"),
		zap.Int("session_id", sessionID), zap.String("token_id", harness.TokenLabel(userToken)))...)

	startURL := rt.Cfg.BaseURL + fmt.Sprintf(apiSessionStart, sessionID)
	req := rt.NewRequest(nil, "POST", startURL, nil, userToken, map[string]string{
		"Accept": "application/json, text/plain, */*",
	})
	resp, _, _, ok := rt.Do(client, req, "session_start")
	if !ok {
		return
	}
	resp.Body.Close()
	metrics.RecordFunnelEvent(s.Name(), "match_found")
	tracer.StepDone("START_SESSION")

	// --- Step 2: connect the SSE stream ---
	rt.Log.Info("Connecting SSE stream", tracer.StepStart("SSE_CONNECT")...)
	streamURL := rt.Cfg.BaseURL + fmt.Sprintf(apiSessionStream, sessionID)
	streamResp, ok := rt.ConnectSSE(nil, sseClient, streamURL, userToken, "sse_connect")
	if !ok {
		return
	}
	defer streamResp.Body.Close()
	tracer.StepDone("SSE_CONNECT")
	rt.Log.Info("SSE stream connected", tracer.StepStart("SOLVE_QUESTIONS")...)

	// --- Step 3: answer questions as they arrive on the stream ---
	var lastAnsweredQuestionID int
	harness.ReadSSE(streamResp.Body, func(event, data string) bool {
		switch event {
		case eventQuestionTick:
			var sd streamData
			if err := json.Unmarshal([]byte(data), &sd); err != nil {
				return true
			}
			questionID := sd.Question.ID
			if questionID != 0 && len(sd.Question.Options) > 0 && questionID != lastAnsweredQuestionID {
				lastAnsweredQuestionID = questionID
				rt.Log.Info("New question on screen", append(tracer.Fields(),
					zap.Int("session_id", sessionID), zap.Int("question_id", questionID))...)
				metrics.QuestionsSeenTotal.WithLabelValues(s.Name()).Inc()

				optionID := sd.Question.Options[rand.Intn(len(sd.Question.Options))].ID
				go s.submitAnswer(sessionID, questionID, optionID, userToken, tracer)
			}
		case eventGameFinished:
			rt.Log.Info("Game finished successfully", append(tracer.Fields(),
				zap.Int("session_id", sessionID), zap.String("token_id", harness.TokenLabel(userToken)))...)
			return false
		}
		return true
	})

	tracer.StepDone("SOLVE_QUESTIONS")
	tracer.StepStart("FLOW_COMPLETE")
	tracer.StepDone("FLOW_COMPLETE")
	rt.Log.Info("FLOW_SUMMARY", tracer.Success()...)
	metrics.RecordFunnelEvent(s.Name(), "match_completed")
}

func (s *Scenario) submitAnswer(sessionID, questionID, optionID int, token string, tracer *metrics.FlowTracer) {
	rt := s.rt

	thinkTime := rt.ThinkTime()
	rt.Log.Debug("Thinking before answering", append(tracer.Fields(),
		zap.Duration("think_time", thinkTime), zap.Int("question_id", questionID))...)
	time.Sleep(thinkTime)

	payload, _ := json.Marshal(answerPayload{QuestionID: questionID, OptionID: optionID})
	answerURL := rt.Cfg.BaseURL + fmt.Sprintf(apiSessionAnswer, sessionID)

	client, _ := rt.Clients(token)
	req := rt.NewRequest(nil, "POST", answerURL, payload, token, map[string]string{
		"Content-Type": "application/json",
	})
	resp, _, failBody, ok := rt.Do(client, req, "submit_answer")
	if !ok {
		if resp != nil {
			rt.Log.Warn("Answer rejected", append(tracer.Fields(),
				zap.Int("status_code", resp.StatusCode), zap.String("body", string(failBody)))...)
		} else {
			rt.Log.Error("Failed to submit answer", tracer.Fields()...)
		}
		return
	}
	resp.Body.Close()
	tracer.QuestionAnswered()
}
