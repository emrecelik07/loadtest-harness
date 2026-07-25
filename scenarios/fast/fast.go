// Package fast is a reference scenario: quick 1-v-1 matchmaking. Each
// simulated user joins a matchmaking queue, waits on an SSE stream for the
// "matched" event, then plays the matched session (SSE-driven questions,
// answers POSTed back with a human think-time delay).
//
// Like every scenario, this file contains ONLY target-platform specifics:
// endpoint paths, payload shapes, and SSE event names.
package fast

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
	apiMatchJoin     = "/api/v1/duels/matchmaking/join"
	apiMatchStream   = "/api/v1/duels/matchmaking/stream"
	apiSessionStream = "/api/v1/duels/sessions/%d/stream"
	apiAnswer        = "/api/v1/duels/lobbies/%d/answers"

	eventMatched      = "matched"
	eventLobbyState   = "lobby_state"
	eventQuestionTick = "question_timer_tick"
	eventGameFinished = "game_finished"
)

type matchmakingJoinPayload struct {
	CategoryID int `json:"category_id"`
}

type matchData struct {
	LobbyID int `json:"lobby_id"`
}

type lobbyState struct {
	Status string `json:"status"`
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

type Scenario struct {
	rt *harness.Runtime
}

func New() *Scenario { return &Scenario{} }

func (s *Scenario) Name() string { return "fast" }

func (s *Scenario) Init(rt *harness.Runtime) error {
	s.rt = rt
	return nil
}

// RunUser is called repeatedly by boomer for each concurrent virtual user
// slot. Each call checks a unique token out of the pool (preventing 401
// self-matching errors), joins the fast matchmaking queue, waits for a match
// via SSE, then solves the matched session.
func (s *Scenario) RunUser() {
	rt := s.rt

	userToken := rt.Tokens.Get()
	defer rt.Tokens.Put(userToken)

	metrics.ActiveUsersGauge.Inc()
	defer metrics.ActiveUsersGauge.Dec()
	metrics.RecordFunnelEvent(s.Name(), "join_queue")

	tracer := metrics.NewFlowTracer(s.Name(), "fast", 5)
	defer func() {
		if !tracer.Handled {
			rt.Log.Warn("FLOW_SUMMARY", tracer.Fail(tracer.LastCompletedStep, "Unexpected exit")...)
		}
	}()
	tracer.StepStart("ACQUIRE_TOKEN")
	tracer.StepDone("ACQUIRE_TOKEN")

	client, sseClient := rt.Clients(userToken)

	// --- Step 1: join the matchmaking queue ---
	rt.Log.Info("Joining fast matchmaking queue", append(tracer.StepStart("JOIN_MATCHMAKING"),
		zap.String("token_id", harness.TokenLabel(userToken)))...)

	payload, _ := json.Marshal(matchmakingJoinPayload{CategoryID: 1})
	req := rt.NewRequest(nil, "POST", rt.Cfg.BaseURL+apiMatchJoin, payload, userToken, map[string]string{
		"Content-Type": "application/json",
		"Accept":       "application/json, text/plain, */*",
	})
	resp, _, _, ok := rt.Do(client, req, "fast_match_join")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.StepDone("JOIN_MATCHMAKING")

	// --- Step 2: wait on the matchmaking SSE stream for "matched" ---
	rt.Log.Info("Connecting matchmaking SSE stream", tracer.StepStart("WAIT_FOR_MATCH")...)
	queuedAt := time.Now()
	streamResp, ok := rt.ConnectSSE(nil, sseClient, rt.Cfg.BaseURL+apiMatchStream, userToken, "fast_match_stream")
	if !ok {
		return
	}

	matchedLobbyID := 0
	err := harness.ReadSSE(streamResp.Body, func(event, data string) bool {
		if event == eventMatched {
			var md matchData
			if jsonErr := json.Unmarshal([]byte(data), &md); jsonErr != nil {
				rt.Log.Error("Failed to parse match data", append(tracer.Fields(), zap.Error(jsonErr))...)
				return false
			}
			matchedLobbyID = md.LobbyID
			return false
		}
		// Ignore searching_started / searching / matched_countdown events.
		return true
	})
	streamResp.Body.Close()

	if matchedLobbyID == 0 {
		rt.Log.Warn("Matchmaking SSE stream closed before a match was found", append(tracer.Fields(), zap.Error(err))...)
		return
	}

	rt.Log.Info("Match found!", append(tracer.Fields(),
		zap.Int("lobby_id", matchedLobbyID), zap.String("token_id", harness.TokenLabel(userToken)))...)
	metrics.RecordFunnelEvent(s.Name(), "match_found")
	metrics.MatchmakingWaitDuration.Observe(time.Since(queuedAt).Seconds())
	tracer.StepDone("WAIT_FOR_MATCH")

	s.solveMatch(userToken, matchedLobbyID, tracer)
}

// solveMatch connects to the matched session's SSE stream and answers
// questions as they arrive. The match starts automatically once both
// players connect. Reconnects up to 5 times on server-side stream closes.
func (s *Scenario) solveMatch(userToken string, sessionID int, tracer *metrics.FlowTracer) {
	rt := s.rt
	_, sseClient := rt.Clients(userToken)

	rt.Log.Info("Connecting session SSE stream", append(tracer.StepStart("SOLVE_QUESTIONS"),
		zap.Int("session_id", sessionID))...)
	streamURL := rt.Cfg.BaseURL + fmt.Sprintf(apiSessionStream, sessionID)

	var lastAnsweredQuestionID int
	matchCompleted := false

	for reconnectAttempts := 0; reconnectAttempts < 5; reconnectAttempts++ {
		streamResp, ok := rt.ConnectSSE(nil, sseClient, streamURL, userToken, "fast_match_connect")
		if !ok {
			time.Sleep(2 * time.Second)
			continue
		}

		err := harness.ReadSSE(streamResp.Body, func(event, data string) bool {
			switch event {
			case eventLobbyState:
				var state lobbyState
				if json.Unmarshal([]byte(data), &state) == nil {
					if state.Status == "FINISHED" || state.Status == "ABANDONED" {
						matchCompleted = true
						rt.Log.Info("Match ended", append(tracer.Fields(),
							zap.Int("session_id", sessionID), zap.String("status", state.Status),
							zap.String("token_id", harness.TokenLabel(userToken)))...)
						return false
					}
				}
			case eventQuestionTick:
				var sd streamData
				if json.Unmarshal([]byte(data), &sd) == nil {
					questionID := sd.Question.ID
					if questionID != 0 && len(sd.Question.Options) > 0 && questionID != lastAnsweredQuestionID {
						lastAnsweredQuestionID = questionID
						rt.Log.Info("New question on screen", append(tracer.Fields(),
							zap.Int("session_id", sessionID), zap.Int("question_id", questionID))...)
						metrics.QuestionsSeenTotal.WithLabelValues(s.Name()).Inc()

						optionID := sd.Question.Options[rand.Intn(len(sd.Question.Options))].ID
						go s.submitAnswer(sessionID, questionID, optionID, userToken, tracer)
					}
				}
			case eventGameFinished:
				matchCompleted = true
				rt.Log.Info("Game finished successfully", append(tracer.Fields(),
					zap.Int("session_id", sessionID), zap.String("token_id", harness.TokenLabel(userToken)))...)
				return false
			}
			return true
		})
		streamResp.Body.Close()

		if matchCompleted {
			break
		}
		if err == nil {
			break // handler stopped deliberately without completing — give up
		}
		if harness.IsBenignStreamError(err) {
			rt.Log.Warn("SSE stream closed by server (EOF or timeout), reconnecting...", tracer.Fields()...)
		} else {
			rt.Log.Error("SSE stream read error", append(tracer.Fields(), zap.Error(err))...)
		}
		time.Sleep(2 * time.Second)
	}

	if !matchCompleted {
		rt.Log.Warn("SSE stream broke unexpectedly (all attempts failed)", tracer.Fields()...)
		return
	}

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
	client, _ := rt.Clients(token)
	req := rt.NewRequest(nil, "POST", rt.Cfg.BaseURL+fmt.Sprintf(apiAnswer, sessionID), payload, token, map[string]string{
		"Content-Type": "application/json",
	})
	resp, _, _, ok := rt.Do(client, req, "submit_answer")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.QuestionAnswered()
}
