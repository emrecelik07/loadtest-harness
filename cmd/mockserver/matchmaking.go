package main

import (
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	// opponentTimeout is how long a match waits for its second player.
	opponentTimeout = 10 * time.Second
	// matchTTL is how long a match stays known to the server. It outlives the
	// game so that answers still "being thought about" are accepted.
	matchTTL = time.Minute
)

// match is one 1-v-1 game. ready closes when both players are connected;
// startedAt may only be read after that.
type match struct {
	players   [2]string
	connected map[string]bool
	ready     chan struct{}
	startedAt time.Time
}

// ticket is one player's place in the queue. The match ID is delivered on a
// buffered channel, so pairing never waits for a player to be listening.
type ticket struct {
	token   string
	matched chan int
}

type matchmaker struct {
	mu      sync.Mutex
	tickets map[string]*ticket // by token
	waiting *ticket            // the player without an opponent, if any
	matches map[int]*match
	nextID  int
}

func newMatchmaker() *matchmaker {
	return &matchmaker{tickets: map[string]*ticket{}, matches: map[int]*match{}}
}

// join queues a player, pairing them at once if somebody is waiting. It
// reports false if the player is already in the queue.
func (m *matchmaker) join(token string, ttl time.Duration) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.tickets[token] != nil {
		return false
	}
	t := &ticket{token: token, matched: make(chan int, 1)}
	m.tickets[token] = t

	if m.waiting == nil {
		m.waiting = t
		return true
	}

	opponent := m.waiting
	m.waiting = nil
	m.nextID++
	id := m.nextID
	m.matches[id] = &match{
		players:   [2]string{opponent.token, token},
		connected: map[string]bool{},
		ready:     make(chan struct{}),
	}
	time.AfterFunc(ttl, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		delete(m.matches, id)
	})
	opponent.matched <- id
	t.matched <- id
	return true
}

func (m *matchmaker) ticket(token string) *ticket {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tickets[token]
}

// leave gives up a player's place in the queue.
func (m *matchmaker) leave(t *ticket) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.waiting == t {
		m.waiting = nil
	}
	if m.tickets[t.token] == t {
		delete(m.tickets, t.token)
	}
}

// find returns a match, but only to one of its two players.
func (m *matchmaker) find(id int, token string) *match {
	m.mu.Lock()
	defer m.mu.Unlock()
	if g := m.matches[id]; g != nil && (g.players[0] == token || g.players[1] == token) {
		return g
	}
	return nil
}

// connect marks a player present and starts the game once both are.
func (m *matchmaker) connect(g *match, token string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if g.connected[token] {
		return
	}
	g.connected[token] = true
	if len(g.connected) == len(g.players) {
		g.startedAt = time.Now()
		close(g.ready)
	}
}

// --- handlers ---

func (s *server) joinQueue(w http.ResponseWriter, _ *http.Request, token string) {
	gameLength := time.Duration(s.questions) * s.interval
	if !s.mm.join(token, gameLength+opponentTimeout+matchTTL) {
		writeError(w, http.StatusConflict, "already in queue")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "QUEUED"})
}

func (s *server) streamQueue(w http.ResponseWriter, r *http.Request, token string) {
	t := s.mm.ticket(token)
	if t == nil {
		writeError(w, http.StatusConflict, "not in queue")
		return
	}
	defer s.mm.leave(t)

	out := openStream(w)
	out.send("searching_started", map[string]any{})
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case id := <-t.matched:
			out.send("matched", map[string]int{"lobby_id": id})
			return
		case <-ticker.C:
			if !out.send("searching", map[string]any{}) {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}

func (s *server) streamMatch(w http.ResponseWriter, r *http.Request, token string) {
	g := s.matchFor(w, r, token)
	if g == nil {
		return
	}
	s.mm.connect(g, token)

	out := openStream(w)
	out.send("lobby_state", map[string]string{"status": "WAITING"})
	select {
	case <-g.ready:
	case <-time.After(opponentTimeout):
		out.send("lobby_state", map[string]string{"status": "ABANDONED"})
		return
	case <-r.Context().Done():
		return
	}
	out.send("lobby_state", map[string]string{"status": "IN_PROGRESS"})
	s.playQuestions(r, out, g.startedAt)
}

func (s *server) answerMatch(w http.ResponseWriter, r *http.Request, token string) {
	if s.matchFor(w, r, token) != nil {
		s.acceptAnswer(w, r)
	}
}

func (s *server) matchFor(w http.ResponseWriter, r *http.Request, token string) *match {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err == nil {
		if g := s.mm.find(id, token); g != nil {
			return g
		}
	}
	writeError(w, http.StatusNotFound, "unknown match")
	return nil
}
