package metrics

import (
	"fmt"
	"math/rand"
	"time"

	"go.uber.org/zap"
)

type FlowTracer struct {
	TraceID           string
	Mode              string
	Role              string
	StartTime         time.Time
	TotalSteps        int
	CurrentStep       int
	QuestionsAnswered int
	LastCompletedStep string
	// Handled is set once a terminal outcome (Success/Fail/GaveUp) has been
	// logged, so a caller's deferred catch-all doesn't also log a second,
	// contradictory "unexpected exit" for the same flow.
	Handled bool
}

func NewFlowTracer(mode, role string, totalSteps int) *FlowTracer {
	// Generate a short 4-hex-char ID
	hexChars := "0123456789ABCDEF"
	idBytes := make([]byte, 4)
	for i := range idBytes {
		idBytes[i] = hexChars[rand.Intn(len(hexChars))]
	}
	traceID := fmt.Sprintf("%s-%s", mode, string(idBytes))

	return &FlowTracer{
		TraceID:    traceID,
		Mode:       mode,
		Role:       role,
		StartTime:  time.Now(),
		TotalSteps: totalSteps,
	}
}

func (ft *FlowTracer) Fields() []zap.Field {
	return []zap.Field{
		zap.String("trace_id", ft.TraceID),
		zap.String("mode", ft.Mode),
		zap.String("role", ft.Role),
	}
}

func (ft *FlowTracer) StepStart(stepName string) []zap.Field {
	ft.CurrentStep++
	fields := ft.Fields()
	fields = append(fields, zap.String("step", fmt.Sprintf("%d/%d %s", ft.CurrentStep, ft.TotalSteps, stepName)))
	return fields
}

func (ft *FlowTracer) StepDone(stepName string) {
	ft.LastCompletedStep = stepName
}

func (ft *FlowTracer) QuestionAnswered() {
	ft.QuestionsAnswered++
}

func (ft *FlowTracer) Success() []zap.Field {
	duration := time.Since(ft.StartTime)
	RecordFlowOutcome(ft.Mode, ft.Role, "SUCCESS", "")
	ft.Handled = true

	fields := ft.Fields()
	fields = append(fields,
		zap.String("outcome", "SUCCESS"),
		zap.String("steps_completed", fmt.Sprintf("%d/%d", ft.CurrentStep, ft.TotalSteps)),
		zap.Int("questions_answered", ft.QuestionsAnswered),
		zap.String("duration", duration.String()),
	)
	return fields
}

func (ft *FlowTracer) Fail(stepName, reason string) []zap.Field {
	duration := time.Since(ft.StartTime)
	RecordFlowOutcome(ft.Mode, ft.Role, "FAILED", stepName)
	ft.Handled = true

	fields := ft.Fields()
	fields = append(fields,
		zap.String("outcome", "FAILED"),
		zap.String("failed_at", stepName),
		zap.String("steps_completed", fmt.Sprintf("%d/%d", ft.CurrentStep, ft.TotalSteps)),
		zap.String("error", reason),
		zap.String("duration", duration.String()),
	)
	return fields
}

// GaveUp records a deliberate abandonment (e.g. a duel-mode host whose lobby
// never filled within LobbyFillTimeout) distinctly from a genuine failure --
// same shape as Fail, but a different outcome label so it doesn't get
// counted alongside real errors in loadtest_flow_outcomes_total.
func (ft *FlowTracer) GaveUp(stepName, reason string) []zap.Field {
	duration := time.Since(ft.StartTime)
	RecordFlowOutcome(ft.Mode, ft.Role, "GAVE_UP", stepName)
	ft.Handled = true

	fields := ft.Fields()
	fields = append(fields,
		zap.String("outcome", "GAVE_UP"),
		zap.String("gave_up_at", stepName),
		zap.String("steps_completed", fmt.Sprintf("%d/%d", ft.CurrentStep, ft.TotalSteps)),
		zap.String("reason", reason),
		zap.String("duration", duration.String()),
	)
	return fields
}
