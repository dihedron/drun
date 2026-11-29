package fsm

import (
	"testing"
	"time"
)

// drun-audit-fixes.md A-4: reading the peers does not wait for an apply
// (or a restore) holding the FSM's lock
func TestPeersDoNotWaitForApply(t *testing.T) {
	f := New(nil, nil)
	f.mu.Lock()
	defer f.mu.Unlock()
	got := make(chan map[string]string, 1)
	go func() { got <- f.Peers() }()
	select {
	case <-got:
	case <-time.After(time.Second):
		t.Fatal("Peers waited for the FSM's lock")
	}
}
