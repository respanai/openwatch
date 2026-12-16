package openwatch

import "testing"

// TestN16TransitionNeverLeavesClosingForReconnecting verifies that once a stream
// enters StreamStateClosing, transition() never moves it back to StreamStateReconnecting
// or StreamStateOpen (only StreamStateClosed or StreamStateFailed are allowed).
func TestN16TransitionNeverLeavesClosingForReconnecting(t *testing.T) {
	s := &Stream{state: StreamStateClosing}

	s.transition(StreamStateReconnecting, nil)
	if s.State() != StreamStateClosing {
		t.Fatalf("N16 violation: Closing transitioned to %q on Reconnecting", s.State())
	}

	s.transition(StreamStateOpen, nil)
	if s.State() != StreamStateClosing {
		t.Fatalf("N16 violation: Closing transitioned to %q on Open", s.State())
	}

	s.transition(StreamStateClosed, nil)
	if s.State() != StreamStateClosed {
		t.Fatalf("expected Closing -> Closed, got %q", s.State())
	}

	s2 := &Stream{state: StreamStateClosing}
	s2.transition(StreamStateFailed, ErrTransport)
	if s2.State() != StreamStateFailed {
		t.Fatalf("expected Closing -> Failed, got %q", s2.State())
	}
}
