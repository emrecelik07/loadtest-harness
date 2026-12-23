package harness

import (
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

type sseEvent struct{ name, data string }

// readAll collects every event, stopping after the one named stopAt.
func readAll(input, stopAt string) ([]sseEvent, error) {
	var got []sseEvent
	err := ReadSSE(strings.NewReader(input), func(event, data string) bool {
		got = append(got, sseEvent{event, data})
		return event != stopAt
	})
	return got, err
}

func TestReadSSEParsesEventsUntilStreamCloses(t *testing.T) {
	want := []sseEvent{{"matched", `{"lobby_id":7}`}, {"tick", "1"}, {"tick", "2"}}
	input := ": keep-alive\n\n" +
		"event: matched\ndata: {\"lobby_id\":7}\n\n" +
		"id: 42\nevent: tick\ndata: 1\n\n" +
		"event: tick\ndata: 2\n\n"

	for name, in := range map[string]string{
		"LF":   input,
		"CRLF": strings.ReplaceAll(input, "\n", "\r\n"),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := readAll(in, "")
			if !errors.Is(err, io.EOF) {
				t.Errorf("err = %v, want io.EOF", err)
			}
			if !slices.Equal(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
	}
}

func TestReadSSEStopsWhenHandlerReturnsFalse(t *testing.T) {
	got, err := readAll("event: done\ndata: x\n\nevent: late\ndata: y\n\n", "done")
	if err != nil {
		t.Errorf("err = %v, want nil on a deliberate stop", err)
	}
	if want := []sseEvent{{"done", "x"}}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// Guards against swapping the reader for a bufio.Scanner, which fails on
// lines longer than 64 KiB.
func TestReadSSEHandlesLongDataLines(t *testing.T) {
	long := strings.Repeat("x", 200_000)
	got, _ := readAll("event: state\ndata: "+long+"\n\n", "")
	if len(got) != 1 || got[0].data != long {
		t.Errorf("long data line was not delivered intact (%d events)", len(got))
	}
}
