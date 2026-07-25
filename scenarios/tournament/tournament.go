// Package tournament is a reference scenario for competitive tournament
// flows with pre-game category ban/pick phases. It mixes two player
// populations in one run: 70% solo-queue users (create a single-member
// party, queue, wait for a match) and 30% duo parties (a leader creates a
// party and publishes an invite; a joiner picks it up; the leader queues
// the full party). Both then play the matched game: ban phase → pick phase
// → SSE-driven questions.
//
// This scenario was originally built for a Teknofest tournament mode, which
// is why the reference endpoint paths contain /teknofest/. Like every
// scenario, this file contains ONLY target-platform specifics.
package tournament

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"time"

	"go.uber.org/zap"

	"loadharness/pkg/harness"
	"loadharness/pkg/metrics"
)

// Target-platform API surface used by this scenario.
const (
	apiParties     = "/api/v1/teknofest/parties"
	apiPartyJoin   = "/api/v1/teknofest/parties/join"
	apiPartyStream = "/api/v1/teknofest/parties/me/stream"
	apiMatchJoin   = "/api/v1/teknofest/matchmaking/join"
	apiMatchStream = "/api/v1/teknofest/matches/%d/stream"
	apiMatchAnswer = "/api/v1/teknofest/matches/%d/answers"
	apiMatchBan    = "/api/v1/teknofest/matches/%d/category-bans"
	apiMatchPick   = "/api/v1/teknofest/matches/%d/category-picks"

	eventMatched      = "matched"
	eventLobbyState   = "lobby_state"
	eventBanPhase     = "ban_phase"
	eventPickPhase    = "pick_phase"
	eventQuestionTick = "question_timer_tick"

	// matchmakingMode is the queue mode payload the reference platform
	// expects; categoryCount bounds the random ban/pick category roll.
	matchmakingPayload = `{"mode":"TEK_CIFT","team_id":0}`
	categoryCount      = 7
)

type partyJoinPayload struct {
	InviteToken string `json:"invite_token"`
}

type partyCreateResponse struct {
	InviteToken string `json:"invite_token"`
}

type matchData struct {
	MatchID int `json:"lobby_id"`
}

type lobbyState struct {
	Status string `json:"status"`
}

type streamData struct {
	OrderIndex int `json:"order_index"`
	Question   struct {
		ID      int `json:"id"`
		Options []struct {
			ID int `json:"id"`
		} `json:"options"`
	} `json:"question"`
}

type answerPayload struct {
	QuestionID       int `json:"question_id"`
	SelectedOptionID int `json:"selected_option_id"`
	RoundIndex       int `json:"round_index"`
}

type categoryPayload struct {
	CategoryID int `json:"category_id"`
}

type phaseData struct {
	IsLeader bool `json:"is_leader"`
}

type inviteMsg struct {
	Token     string
	CreatedAt time.Time
}

type Scenario struct {
	rt          *harness.Runtime
	openParties chan inviteMsg
}

func New() *Scenario { return &Scenario{} }

func (s *Scenario) Name() string { return "tournament" }

func (s *Scenario) Init(rt *harness.Runtime) error {
	s.rt = rt
	s.openParties = make(chan inviteMsg, 50000)
	return nil
}

// RunUser is called repeatedly by boomer for each concurrent virtual user
// slot. Each call draws a token exclusively from the pool, then either
// enters the solo matchmaking flow (70%) or the duo party flow (30%).
func (s *Scenario) RunUser() {
	rt := s.rt

	userToken := rt.Tokens.Get()
	defer rt.Tokens.Put(userToken)

	metrics.ActiveUsersGauge.Inc()
	defer metrics.ActiveUsersGauge.Dec()
	metrics.RecordFunnelEvent(s.Name(), "join_queue")

	if rand.Float32() < 0.70 {
		s.runSolo(userToken)
		return
	}

	// Duo flow: joiner if an invite is waiting, leader otherwise.
	select {
	case invite := <-s.openParties:
		if time.Since(invite.CreatedAt) > 60*time.Second {
			rt.Log.Debug("Skipped stale invite token", zap.String("invite_token", invite.Token))
			return
		}
		s.runDuoJoiner(userToken, invite.Token)
	default:
		s.runDuoLeader(userToken)
	}
}

// runSolo: create a single-member party → queue → wait for match → play.
func (s *Scenario) runSolo(userToken string) {
	rt := s.rt
	tracer := metrics.NewFlowTracer(s.Name(), "solo", 6)
	defer func() {
		if !tracer.Handled {
			rt.Log.Warn("FLOW_SUMMARY", tracer.Fail(tracer.LastCompletedStep, "Unexpected exit")...)
		}
	}()
	tracer.StepStart("ACQUIRE_TOKEN")
	tracer.StepDone("ACQUIRE_TOKEN")

	client, _ := rt.Clients(userToken)

	// 1. Create a party for solo queueing.
	rt.Log.Info("Creating solo party", append(tracer.StepStart("CREATE_PARTY"),
		zap.String("token_id", harness.TokenLabel(userToken)))...)
	resp, _, _, ok := s.doJSON(client, apiParties, []byte("{}"), userToken, "tournament_solo_party")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.StepDone("CREATE_PARTY")

	// 2. Join the matchmaking queue.
	rt.Log.Info("Solo matchmaking join", append(tracer.StepStart("JOIN_MATCHMAKING"),
		zap.String("token_id", harness.TokenLabel(userToken)))...)
	resp, _, _, ok = s.doJSON(client, apiMatchJoin, []byte(matchmakingPayload), userToken, "tournament_solo_join")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.StepDone("JOIN_MATCHMAKING")

	// 3. Wait for the "matched" event on the party stream.
	rt.Log.Info("Waiting for match via SSE", append(tracer.StepStart("WAIT_FOR_MATCH"),
		zap.String("token_id", harness.TokenLabel(userToken)))...)
	matchID, ok := s.waitForMatch(userToken, tracer)
	if !ok {
		return
	}
	tracer.StepDone("WAIT_FOR_MATCH")

	// 4. Play the match.
	s.solveMatch(userToken, matchID, tracer)
}

// runDuoJoiner: join an open party via invite → wait for match → play.
func (s *Scenario) runDuoJoiner(userToken, inviteToken string) {
	rt := s.rt
	tracer := metrics.NewFlowTracer(s.Name(), "duo_joiner", 6)
	defer func() {
		if !tracer.Handled {
			rt.Log.Warn("FLOW_SUMMARY", tracer.Fail(tracer.LastCompletedStep, "Unexpected exit")...)
		}
	}()
	tracer.StepStart("ACQUIRE_TOKEN")
	tracer.StepDone("ACQUIRE_TOKEN")

	client, _ := rt.Clients(userToken)

	rt.Log.Info("Joining party", append(tracer.StepStart("JOIN_PARTY"),
		zap.String("invite_token", inviteToken), zap.String("token_id", harness.TokenLabel(userToken)))...)
	payload, _ := json.Marshal(partyJoinPayload{InviteToken: inviteToken})
	resp, _, _, ok := s.doJSON(client, apiPartyJoin, payload, userToken, "tournament_party_join")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.StepDone("JOIN_PARTY")

	rt.Log.Info("Waiting for match via SSE", tracer.StepStart("WAIT_FOR_MATCH")...)
	matchID, ok := s.waitForMatch(userToken, tracer)
	if !ok {
		return
	}
	tracer.StepDone("WAIT_FOR_MATCH")

	s.solveMatch(userToken, matchID, tracer)
}

// runDuoLeader: create a party → publish the invite → queue the party →
// wait for match → play.
func (s *Scenario) runDuoLeader(userToken string) {
	rt := s.rt
	tracer := metrics.NewFlowTracer(s.Name(), "duo_leader", 7)
	defer func() {
		if !tracer.Handled {
			rt.Log.Warn("FLOW_SUMMARY", tracer.Fail(tracer.LastCompletedStep, "Unexpected exit")...)
		}
	}()
	tracer.StepStart("ACQUIRE_TOKEN")
	tracer.StepDone("ACQUIRE_TOKEN")

	client, _ := rt.Clients(userToken)

	// 1. Create the party → get an invite token.
	rt.Log.Info("Duo leader creating party", append(tracer.StepStart("CREATE_PARTY"),
		zap.String("token_id", harness.TokenLabel(userToken)))...)
	resp, _, _, ok := s.doJSON(client, apiParties, []byte("{}"), userToken, "tournament_party_create")
	if !ok {
		return
	}
	var pr partyCreateResponse
	err := json.NewDecoder(resp.Body).Decode(&pr)
	resp.Body.Close()
	if err != nil {
		rt.Log.Error("Failed to parse party response", append(tracer.Fields(), zap.Error(err))...)
		return
	}
	tracer.StepDone("CREATE_PARTY")

	// 2. Publish the invite token so a joiner slot can pick it up.
	rt.Log.Info("Publishing invite token", append(tracer.StepStart("SHARE_INVITE"),
		zap.String("invite_token", pr.InviteToken), zap.String("token_id", harness.TokenLabel(userToken)))...)
	s.openParties <- inviteMsg{Token: pr.InviteToken, CreatedAt: time.Now()}

	// 3. Give the joiner a moment to pick it up and join.
	time.Sleep(1500 * time.Millisecond)
	tracer.StepDone("SHARE_INVITE")

	// 4. Queue the full party.
	rt.Log.Info("Leader matchmaking join", tracer.StepStart("JOIN_MATCHMAKING")...)
	resp, _, _, ok = s.doJSON(client, apiMatchJoin, []byte(matchmakingPayload), userToken, "tournament_party_queue")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.StepDone("JOIN_MATCHMAKING")

	// 5. Wait for the "matched" event on the party stream.
	rt.Log.Info("Waiting for match via SSE", tracer.StepStart("WAIT_FOR_MATCH")...)
	matchID, ok := s.waitForMatch(userToken, tracer)
	if !ok {
		return
	}
	tracer.StepDone("WAIT_FOR_MATCH")

	s.solveMatch(userToken, matchID, tracer)
}

// doJSON is a small local helper: POST a JSON body to BaseURL+path with the
// standard headers and full instrumentation under the given action name.
func (s *Scenario) doJSON(client *http.Client, path string, body []byte, token, action string) (*http.Response, int64, []byte, bool) {
	req := s.rt.NewRequest(nil, "POST", s.rt.Cfg.BaseURL+path, body, token, map[string]string{
		"Content-Type": "application/json",
		"Accept":       "application/json, text/plain, */*",
	})
	return s.rt.Do(client, req, action)
}

// waitForMatch connects to the party SSE stream and blocks until the
// "matched" event arrives. Returns the match ID and true on success.
func (s *Scenario) waitForMatch(userToken string, tracer *metrics.FlowTracer) (int, bool) {
	rt := s.rt
	_, sseClient := rt.Clients(userToken)

	streamResp, ok := rt.ConnectSSE(nil, sseClient, rt.Cfg.BaseURL+apiPartyStream, userToken, "tournament_party_stream")
	if !ok {
		return 0, false
	}
	defer streamResp.Body.Close()

	matchID := 0
	harness.ReadSSE(streamResp.Body, func(event, data string) bool {
		if event == eventMatched {
			var md matchData
			if json.Unmarshal([]byte(data), &md) == nil {
				matchID = md.MatchID
				return false
			}
		}
		return true
	})

	if matchID == 0 {
		rt.Log.Warn("SSE stream closed, no match found", tracer.Fields()...)
		return 0, false
	}

	rt.Log.Info("Match found!", append(tracer.Fields(),
		zap.Int("match_id", matchID), zap.String("token_id", harness.TokenLabel(userToken)))...)
	metrics.RecordFunnelEvent(s.Name(), "match_found")
	return matchID, true
}

// solveMatch connects to the match's SSE stream and handles the full game
// lifecycle: ban phase, pick phase, questions, and match completion.
// Reconnects up to 5 times on server-side stream closes.
func (s *Scenario) solveMatch(userToken string, matchID int, tracer *metrics.FlowTracer) {
	rt := s.rt
	_, sseClient := rt.Clients(userToken)

	rt.Log.Info("Connecting match SSE stream", append(tracer.StepStart("SOLVE_MATCH"),
		zap.Int("match_id", matchID))...)
	streamURL := rt.Cfg.BaseURL + fmt.Sprintf(apiMatchStream, matchID)

	var lastAnsweredQuestionID int
	var banSubmitted, pickSubmitted bool
	matchCompleted := false

	for reconnectAttempts := 0; reconnectAttempts < 5; reconnectAttempts++ {
		streamResp, ok := rt.ConnectSSE(nil, sseClient, streamURL, userToken, "tournament_match_connect")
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
							zap.Int("match_id", matchID), zap.String("status", state.Status),
							zap.String("token_id", harness.TokenLabel(userToken)))...)
						return false
					}
				}

			case eventBanPhase:
				if !banSubmitted {
					var pd phaseData
					if json.Unmarshal([]byte(data), &pd) == nil {
						banSubmitted = true
						if pd.IsLeader {
							go s.submitCategory(matchID, apiMatchBan, userToken, "tournament_ban", tracer)
						} else {
							rt.Log.Debug("Ban phase: not the leader, no request sent",
								zap.String("token_id", harness.TokenLabel(userToken)))
						}
					}
				}

			case eventPickPhase:
				if !pickSubmitted {
					pickSubmitted = true
					go s.submitCategory(matchID, apiMatchPick, userToken, "tournament_pick", tracer)
				}

			case eventQuestionTick:
				var sd streamData
				if json.Unmarshal([]byte(data), &sd) == nil {
					questionID := sd.Question.ID
					if questionID != 0 && len(sd.Question.Options) > 0 && questionID != lastAnsweredQuestionID {
						lastAnsweredQuestionID = questionID
						rt.Log.Info("New question on screen", append(tracer.Fields(),
							zap.Int("match_id", matchID), zap.Int("question_id", questionID))...)
						metrics.QuestionsSeenTotal.WithLabelValues(s.Name()).Inc()

						optionID := sd.Question.Options[rand.Intn(len(sd.Question.Options))].ID
						go s.submitAnswer(matchID, questionID, optionID, sd.OrderIndex, userToken, tracer)
					}
				}
			}
			return true
		})
		streamResp.Body.Close()

		if matchCompleted {
			break
		}
		if err == nil {
			break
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

	tracer.StepDone("SOLVE_MATCH")
	tracer.StepStart("FLOW_COMPLETE")
	tracer.StepDone("FLOW_COMPLETE")
	rt.Log.Info("FLOW_SUMMARY", tracer.Success()...)
	metrics.RecordFunnelEvent(s.Name(), "match_completed")
}

// submitCategory POSTs a random category to a ban or pick endpoint.
func (s *Scenario) submitCategory(matchID int, pathTemplate, token, action string, tracer *metrics.FlowTracer) {
	rt := s.rt
	categoryID := rand.Intn(categoryCount) + 1
	payload, _ := json.Marshal(categoryPayload{CategoryID: categoryID})

	client, _ := rt.Clients(token)
	req := rt.NewRequest(nil, "POST", rt.Cfg.BaseURL+fmt.Sprintf(pathTemplate, matchID), payload, token, map[string]string{
		"Content-Type": "application/json",
	})
	resp, _, _, ok := rt.Do(client, req, action)
	if !ok {
		return
	}
	resp.Body.Close()
	rt.Log.Info("Category submitted", append(tracer.Fields(),
		zap.String("action", action), zap.Int("match_id", matchID), zap.Int("category_id", categoryID))...)
}

func (s *Scenario) submitAnswer(matchID, questionID, optionID, roundIndex int, token string, tracer *metrics.FlowTracer) {
	rt := s.rt

	thinkTime := rt.ThinkTime()
	rt.Log.Debug("Thinking before answering", append(tracer.Fields(),
		zap.Duration("think_time", thinkTime), zap.Int("question_id", questionID))...)
	time.Sleep(thinkTime)

	payload, _ := json.Marshal(answerPayload{
		QuestionID:       questionID,
		SelectedOptionID: optionID,
		RoundIndex:       roundIndex,
	})
	client, _ := rt.Clients(token)
	req := rt.NewRequest(nil, "POST", rt.Cfg.BaseURL+fmt.Sprintf(apiMatchAnswer, matchID), payload, token, map[string]string{
		"Content-Type": "application/json",
	})
	resp, _, _, ok := rt.Do(client, req, "submit_answer")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.QuestionAnswered()
}
