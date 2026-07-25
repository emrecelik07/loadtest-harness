// Package duel is a reference scenario for lobby-based multiplayer flows:
// a host creates a lobby and publishes N-1 invite tokens onto an in-process
// channel; joiner slots pick them up 1:1 and join; the lobby's SSE stream
// then drives voting → questions → answers for everyone. It exercises the
// hardest part of load-testing multiplayer backends — coordinating multiple
// simulated users into the SAME game instance without a coordination
// service — using nothing but a buffered Go channel inside each worker.
//
// Like every scenario, this file contains ONLY target-platform specifics:
// endpoint paths, payload shapes, and SSE event names.
package duel

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"loadharness/pkg/harness"
	"loadharness/pkg/metrics"
)

// Target-platform API surface used by this scenario.
const (
	apiLobbies       = "/api/v1/duels/lobbies"
	apiJoin          = "/api/v1/duels/join"
	apiLobbyStart    = "/api/v1/duels/lobbies/%d/start"
	apiLobbyVote     = "/api/v1/duels/lobbies/%d/vote"
	apiLobbyLeave    = "/api/v1/duels/lobbies/%d/leave"
	apiLobbyAnswer   = "/api/v1/duels/lobbies/%d/answers"
	apiLobbyStream   = "/api/v1/duels/lobbies/%d/stream"
	apiSessionStream = "/api/v1/duels/sessions/%d/stream"

	eventLobbyState     = "lobby_state"
	eventLobbyAbandoned = "lobby_abandoned"
	eventVotingStarted  = "voting_started"
	eventPlayerJoined   = "player_joined"
	eventGameStarting   = "game_starting"
	eventQuestionTick   = "question_timer_tick"
	eventGameFinished   = "game_finished"
)

type lobbyCreatePayload struct {
	MaxParticipants int `json:"max_participants"`
}

type lobbyResponse struct {
	Lobby struct {
		ID          int    `json:"id"`
		InviteToken string `json:"invite_token"`
	} `json:"lobby"`
}

type joinPayload struct {
	Token string `json:"token"`
}

type joinResponse struct {
	LobbyID int `json:"lobby_id"`
}

type lobbyState struct {
	Status           string `json:"status"`
	ParticipantCount int    `json:"participant_count"`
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

// inviteMsg carries a lobby invite token from a host slot to a joiner slot
// within this worker process, stamped so stale invites can be skipped.
type inviteMsg struct {
	Token     string
	CreatedAt time.Time
}

type Scenario struct {
	rt *harness.Runtime

	// lobbyStartStrategy controls how many joiners a hosted lobby waits for
	// before starting (LOBBY_START_STRATEGY):
	//   immediate — always 2 (host + 1 joiner)
	//   max       — waits for the full MAX_PARTICIPANTS
	//   random    — each lobby independently picks a target in
	//               [2, MAX_PARTICIPANTS], for a realistic mix of lobby sizes
	lobbyStartStrategy string
	maxParticipants    int

	openDuels chan inviteMsg
	initDone  chan struct{}

	localActiveUsers    atomic.Int32
	localCompletedUsers atomic.Int32
}

func New() *Scenario { return &Scenario{} }

func (s *Scenario) Name() string { return "duel" }

// Init kicks off token validation and auth pre-warming ASYNCHRONOUSLY so the
// boomer worker can register with the Locust master immediately (the
// master's --expect-workers-max-wait clock is already ticking); RunUser
// blocks on initDone until that startup work finishes.
func (s *Scenario) Init(rt *harness.Runtime) error {
	s.rt = rt
	s.lobbyStartStrategy = harness.GetEnv("LOBBY_START_STRATEGY", "immediate")
	s.maxParticipants = harness.GetEnvInt("MAX_PARTICIPANTS", 100)
	s.openDuels = make(chan inviteMsg, 50000)
	s.initDone = make(chan struct{})

	go func() {
		rt.ValidateTokens(harness.GetEnv("VALIDATE_PATH", "/api/v1/me/games"))
		rt.PrewarmAuth(harness.GetEnv("PREWARM_PATH", "/api/v1/categories"))
		close(s.initDone)
	}()

	// Periodic status logger.
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		for range ticker.C {
			rt.Log.Info("--- LOAD TEST STATUS ---",
				zap.Int32("active_users", s.localActiveUsers.Load()),
				zap.Int32("completed_users", s.localCompletedUsers.Load()),
			)
		}
	}()

	return nil
}

// RunUser is called repeatedly by boomer for each concurrent virtual user
// slot. Each call checks out a token and either hosts or joins a duel via
// the non-blocking select on the openDuels channel: if an invite is waiting,
// this user becomes a joiner; otherwise it becomes a host and publishes
// invites for future slots.
func (s *Scenario) RunUser() {
	rt := s.rt

	<-s.initDone // wait for validation/pre-warm to complete

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
	defer cancel()

	userToken := rt.Tokens.Get()
	defer rt.Tokens.Put(userToken)

	client, sseClient := rt.Clients(userToken)

	s.localActiveUsers.Add(1)
	defer s.localActiveUsers.Add(-1)
	metrics.ActiveUsersGauge.Inc()
	defer metrics.ActiveUsersGauge.Dec()
	metrics.RecordFunnelEvent(s.Name(), "join_queue")

	var role string
	var inviteToken string

	select {
	case invite := <-s.openDuels:
		if time.Since(invite.CreatedAt) > 60*time.Second {
			rt.Log.Debug("Skipped stale invite token", zap.String("invite_token", invite.Token))
			return // skip this task cycle; boomer will spawn a new one
		}
		role = "joiner"
		inviteToken = invite.Token
	default:
		role = "host"
	}

	if role == "joiner" {
		s.runJoiner(ctx, userToken, inviteToken, client, sseClient)
	} else {
		s.runHost(ctx, userToken, client, sseClient)
	}
}

func (s *Scenario) runJoiner(ctx context.Context, userToken, inviteToken string, client, sseClient *http.Client) {
	rt := s.rt
	tracer := metrics.NewFlowTracer(s.Name(), "joiner", 4)
	defer func() {
		if !tracer.Handled {
			rt.Log.Warn("FLOW_SUMMARY", tracer.Fail(tracer.LastCompletedStep, "Unexpected exit")...)
		}
	}()

	rt.Log.Info("Joining duel (joiner)", append(tracer.StepStart("JOIN_LOBBY"),
		zap.String("token_id", harness.TokenLabel(userToken)), zap.String("invite_token", inviteToken))...)

	payload, _ := json.Marshal(joinPayload{Token: inviteToken})
	resp, _, _, ok := rt.DoRetry(ctx, client, "POST", rt.Cfg.BaseURL+apiJoin, payload, userToken, map[string]string{
		"Content-Type": "application/json",
		"Accept":       "application/json, text/plain, */*",
	}, "duel_join")
	if !ok {
		return
	}

	var jr joinResponse
	err := json.NewDecoder(resp.Body).Decode(&jr)
	resp.Body.Close()
	if err != nil {
		rt.Log.Error("Failed to parse join response", append(tracer.Fields(), zap.Error(err))...)
		return
	}

	rt.Log.Info("Match found!", append(tracer.Fields(),
		zap.Int("lobby_id", jr.LobbyID), zap.String("token_id", harness.TokenLabel(userToken)))...)
	metrics.RecordFunnelEvent(s.Name(), "match_found")
	tracer.StepDone("JOIN_LOBBY")

	s.solveDuel(ctx, userToken, jr.LobbyID, tracer, 0, time.Now(), client, sseClient)
}

func (s *Scenario) runHost(ctx context.Context, userToken string, client, sseClient *http.Client) {
	rt := s.rt
	tracer := metrics.NewFlowTracer(s.Name(), "host", 5)
	defer func() {
		if !tracer.Handled {
			rt.Log.Warn("FLOW_SUMMARY", tracer.Fail(tracer.LastCompletedStep, "Unexpected exit")...)
		}
	}()

	rt.Log.Info("Creating new duel (host)", append(tracer.StepStart("CREATE_LOBBY"),
		zap.String("token_id", harness.TokenLabel(userToken)))...)

	payload, _ := json.Marshal(lobbyCreatePayload{MaxParticipants: s.maxParticipants})
	resp, _, _, ok := rt.DoRetry(ctx, client, "POST", rt.Cfg.BaseURL+apiLobbies, payload, userToken, map[string]string{
		"Content-Type": "application/json",
		"Accept":       "application/json, text/plain, */*",
	}, "duel_host")
	if !ok {
		return
	}

	var lr lobbyResponse
	err := json.NewDecoder(resp.Body).Decode(&lr)
	resp.Body.Close()
	if err != nil {
		rt.Log.Error("Failed to parse lobby response", append(tracer.Fields(), zap.Error(err))...)
		return
	}

	rt.Log.Info("Duel created, publishing invite token", append(tracer.Fields(),
		zap.Int("lobby_id", lr.Lobby.ID), zap.String("invite_token", lr.Lobby.InviteToken),
		zap.String("token_id", harness.TokenLabel(userToken)))...)
	tracer.StepDone("CREATE_LOBBY")

	targetParticipants := 2
	switch s.lobbyStartStrategy {
	case "max":
		targetParticipants = s.maxParticipants
	case "random":
		if s.maxParticipants > 2 {
			targetParticipants = rand.Intn(s.maxParticipants-1) + 2
		}
	}

	// One inviteMsg copy per needed joiner slot — a channel delivers each
	// value to exactly one receiver, so a single copy could only ever pair
	// the host with one joiner regardless of targetParticipants.
	invite := inviteMsg{Token: lr.Lobby.InviteToken, CreatedAt: time.Now()}
	for i := 0; i < targetParticipants-1; i++ {
		s.openDuels <- invite
	}

	s.solveDuel(ctx, userToken, lr.Lobby.ID, tracer, targetParticipants, time.Now(), client, sseClient)
}

// solveDuel connects to the duel lobby's SSE stream and answers questions as
// they arrive. Only the host waits for OTHER players to join, so only the
// host runs a give-up timer: with LOBBY_START_STRATEGY=random and a
// fixed-size user pool, most hosted lobbies never reach their randomly
// rolled target and would otherwise sit stuck until the outer 300s context
// ceiling. Giving up (POST /leave) is what a real bored user would do; it
// also unsticks any joiners already in this lobby via the ABANDONED /
// lobby_abandoned handling below.
func (s *Scenario) solveDuel(ctx context.Context, userToken string, lobbyID int, tracer *metrics.FlowTracer, targetParticipants int, lobbyCreatedAt time.Time, client, sseClient *http.Client) {
	rt := s.rt

	var wg sync.WaitGroup
	defer wg.Wait()

	rt.Log.Info("Connecting SSE stream", append(tracer.StepStart("SSE_CONNECT"), zap.Int("lobby_id", lobbyID))...)

	matchCompleted := false
	matchStarted := false
	inSession := false
	currentParticipants := 1
	var lastAnsweredQuestionID int

	var gaveUp atomic.Bool
	var started atomic.Bool
	giveUpDone := make(chan struct{})
	defer close(giveUpDone)

	if tracer.Role == "host" {
		// Tracked by wg (like startMatch/submitVote/submitAnswer) so solveDuel's
		// deferred wg.Wait() can't return — and let RunUser's deferred cancel()
		// fire on ctx — while leaveLobby is still mid-flight. Without this, a
		// live run showed leaveLobby occasionally failing with "context
		// canceled": the reconnect loop below can independently exhaust its
		// attempts around the same moment the timer fires.
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-time.After(harness.LobbyFillTimeout()):
				if !started.Load() {
					rt.Log.Info("Lobby fill timeout, giving up", append(tracer.Fields(),
						zap.Int("lobby_id", lobbyID), zap.Int("target_participants", targetParticipants))...)
					s.leaveLobby(ctx, lobbyID, userToken, client, tracer)
					gaveUp.Store(true)
				}
			case <-giveUpDone:
			}
		}()
	}

	for reconnectAttempts := 0; reconnectAttempts < 5; reconnectAttempts++ {
		streamURL := rt.Cfg.BaseURL + fmt.Sprintf(apiLobbyStream, lobbyID)
		if inSession {
			streamURL = rt.Cfg.BaseURL + fmt.Sprintf(apiSessionStream, lobbyID)
		}

		streamResp, ok := rt.ConnectSSE(ctx, sseClient, streamURL, userToken, "duel_connect")
		if !ok {
			time.Sleep(2 * time.Second)
			continue
		}
		if reconnectAttempts == 0 {
			tracer.StepDone("SSE_CONNECT")
			rt.Log.Info("SSE stream connected", tracer.StepStart("SOLVE_QUESTIONS")...)
		}

		abandoned := false
		readErr := harness.ReadSSE(streamResp.Body, func(event, data string) bool {
			if event != eventQuestionTick {
				rt.Log.Debug("SSE event received", append(tracer.Fields(),
					zap.String("event", event), zap.Int("data_len", len(data)))...)
			}

			switch event {
			case eventLobbyState:
				var state lobbyState
				if json.Unmarshal([]byte(data), &state) != nil {
					return true
				}
				if state.Status == "FINISHED" {
					rt.Log.Info("Duel finished successfully", append(tracer.Fields(),
						zap.Int("lobby_id", lobbyID), zap.String("status", state.Status),
						zap.String("token_id", harness.TokenLabel(userToken)))...)
					matchCompleted = true
					return false
				}
				if state.Status == "ABANDONED" {
					if gaveUp.Load() {
						rt.Log.Warn("FLOW_SUMMARY", tracer.GaveUp("SSE_CONNECT", "Lobby never reached its target participant count in time")...)
					} else {
						rt.Log.Warn("Duel abandoned", append(tracer.Fields(),
							zap.Int("lobby_id", lobbyID), zap.String("status", state.Status),
							zap.String("token_id", harness.TokenLabel(userToken)))...)
					}
					abandoned = true
					return false
				}

				currentParticipants = state.ParticipantCount

				// Start the match once the target participant count has
				// joined and we are the host.
				if currentParticipants >= targetParticipants && tracer.Role == "host" && state.Status == "WAITING" && !matchStarted {
					matchStarted = true
					started.Store(true)
					metrics.MatchmakingWaitDuration.Observe(time.Since(lobbyCreatedAt).Seconds())
					rt.Log.Info("Target participant count reached, starting duel", tracer.StepStart("START_MATCH")...)
					wg.Add(1)
					go s.startMatch(ctx, &wg, lobbyID, userToken, client, tracer)
				}

			case eventLobbyAbandoned:
				if gaveUp.Load() {
					rt.Log.Warn("FLOW_SUMMARY", tracer.GaveUp("SSE_CONNECT", "Lobby never reached its target participant count in time")...)
				} else {
					rt.Log.Warn("Duel abandoned (lobby_abandoned event)", append(tracer.Fields(), zap.Int("lobby_id", lobbyID))...)
				}
				abandoned = true
				return false

			case eventVotingStarted:
				rt.Log.Info("Voting started, voting for category 1", tracer.Fields()...)
				wg.Add(1)
				go s.submitVote(ctx, &wg, lobbyID, 1, userToken, client, tracer)

			case eventPlayerJoined:
				if tracer.Role == "host" && !matchStarted {
					currentParticipants++
					if currentParticipants >= targetParticipants {
						matchStarted = true
						started.Store(true)
						metrics.MatchmakingWaitDuration.Observe(time.Since(lobbyCreatedAt).Seconds())
						rt.Log.Info("Target participant count reached (player_joined), starting duel", tracer.StepStart("START_MATCH")...)
						wg.Add(1)
						go s.startMatch(ctx, &wg, lobbyID, userToken, client, tracer)
					}
				}

			case eventGameStarting:
				rt.Log.Info("Game starting, will switch to the session stream", tracer.Fields()...)
				inSession = true
				// The server closes the lobby stream shortly after; the
				// reconnect loop then reopens against the session stream URL.

			case eventQuestionTick:
				var sd streamData
				if json.Unmarshal([]byte(data), &sd) != nil {
					return true
				}
				questionID := sd.Question.ID
				if questionID != 0 && len(sd.Question.Options) > 0 && questionID != lastAnsweredQuestionID {
					lastAnsweredQuestionID = questionID
					rt.Log.Info(fmt.Sprintf("Question on screen (#%d)", tracer.QuestionsAnswered+1),
						append(tracer.Fields(), zap.Int("lobby_id", lobbyID), zap.Int("question_id", questionID))...)
					metrics.QuestionsSeenTotal.WithLabelValues(s.Name()).Inc()

					optionID := sd.Question.Options[rand.Intn(len(sd.Question.Options))].ID
					wg.Add(1)
					go s.submitAnswer(ctx, &wg, lobbyID, questionID, optionID, userToken, client, tracer)
				}

			case eventGameFinished:
				rt.Log.Info("Duel finished successfully", tracer.Fields()...)
				matchCompleted = true
				return false
			}
			return true
		})
		streamResp.Body.Close()

		if abandoned {
			return
		}
		if matchCompleted {
			break
		}
		if readErr != nil { // stream broke
			if harness.IsBenignStreamError(readErr) {
				rt.Log.Warn("SSE stream closed by server (EOF or timeout), reconnecting...", tracer.Fields()...)
			} else {
				rt.Log.Error("SSE stream read error", append(tracer.Fields(), zap.Error(readErr))...)
			}
			if gaveUp.Load() {
				rt.Log.Warn("FLOW_SUMMARY", tracer.GaveUp("SSE_CONNECT", "Lobby never reached its target participant count in time (stream closed)")...)
				return
			}
			time.Sleep(1 * time.Second)
			continue
		}
		break
	}

	if matchCompleted {
		tracer.StepDone("SOLVE_QUESTIONS")
		tracer.StepStart("FLOW_COMPLETE")
		tracer.StepDone("FLOW_COMPLETE")
		metrics.RecordFunnelEvent(s.Name(), "match_completed")
		s.localCompletedUsers.Add(1)
		rt.Log.Info("FLOW_SUMMARY", tracer.Success()...)
	}
}

func (s *Scenario) startMatch(ctx context.Context, wg *sync.WaitGroup, lobbyID int, token string, client *http.Client, tracer *metrics.FlowTracer) {
	defer wg.Done()
	rt := s.rt

	resp, _, _, ok := rt.DoRetry(ctx, client, "POST", rt.Cfg.BaseURL+fmt.Sprintf(apiLobbyStart, lobbyID), nil, token, nil, "duel_start")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.StepDone("START_MATCH")
}

func (s *Scenario) submitVote(ctx context.Context, wg *sync.WaitGroup, lobbyID, categoryID int, token string, client *http.Client, tracer *metrics.FlowTracer) {
	defer wg.Done()
	rt := s.rt

	body := []byte(fmt.Sprintf(`{"category_id": %d}`, categoryID))
	resp, _, _, ok := rt.DoRetry(ctx, client, "POST", rt.Cfg.BaseURL+fmt.Sprintf(apiLobbyVote, lobbyID), body, token, map[string]string{
		"Content-Type": "application/json",
	}, "duel_vote")
	if !ok {
		return
	}
	resp.Body.Close()
}

// leaveLobby is called when a host's lobby hasn't reached its target
// participant count within LobbyFillTimeout. Mirrors what a real bored user
// would do (POST /leave) instead of occupying this concurrency slot until
// the outer per-user context deadline force-kills it.
func (s *Scenario) leaveLobby(ctx context.Context, lobbyID int, token string, client *http.Client, tracer *metrics.FlowTracer) {
	rt := s.rt

	resp, _, _, ok := rt.DoRetry(ctx, client, "POST", rt.Cfg.BaseURL+fmt.Sprintf(apiLobbyLeave, lobbyID), nil, token, nil, "duel_leave")
	if !ok {
		return
	}
	resp.Body.Close()
	rt.Log.Info("Lobby never reached its target size, gave up", append(tracer.Fields(), zap.Int("lobby_id", lobbyID))...)
}

func (s *Scenario) submitAnswer(ctx context.Context, wg *sync.WaitGroup, lobbyID, questionID, optionID int, token string, client *http.Client, tracer *metrics.FlowTracer) {
	defer wg.Done()
	rt := s.rt

	thinkTime := rt.ThinkTime()
	rt.Log.Debug("Thinking before answering", append(tracer.Fields(),
		zap.Duration("think_time", thinkTime), zap.Int("question_id", questionID))...)
	select {
	case <-time.After(thinkTime):
	case <-ctx.Done():
		return
	}

	payload, _ := json.Marshal(answerPayload{QuestionID: questionID, OptionID: optionID})
	resp, _, _, ok := rt.DoRetry(ctx, client, "POST", rt.Cfg.BaseURL+fmt.Sprintf(apiLobbyAnswer, lobbyID), payload, token, map[string]string{
		"Content-Type": "application/json",
	}, "submit_answer")
	if !ok {
		return
	}
	resp.Body.Close()
	tracer.QuestionAnswered()
	rt.Log.Info("Question answered successfully", append(tracer.Fields(),
		zap.Int("question_id", questionID), zap.Duration("think_time", thinkTime))...)
}
