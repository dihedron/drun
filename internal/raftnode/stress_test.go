package raftnode

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

// TestStressAddressReuse replaces members at their own addresses for
// DRUN_STRESS (a duration: "make stress", "make soak"), over the real
// transport and gate (drun-audit-fixes.md A-1): each round removes a
// follower, adds a member of a new ID at its address, and transfers
// leadership to it. A newcomer that a stale follower refuses (an
// impersonation by address) cannot win the election. Nodes keep the
// first configuration's voters, which grow stale round after round.
func TestStressAddressReuse(t *testing.T) {
	d, err := time.ParseDuration(os.Getenv("DRUN_STRESS"))
	if err != nil {
		t.Skip("set DRUN_STRESS to a duration to run")
	}
	c := newTestCluster(t, 3, 3)
	for _, id := range c.voters {
		c.start(id)
	}
	deadline := time.Now().Add(d)
	report := time.Now().Add(time.Minute)
	rounds := 0
	for time.Now().Before(deadline) {
		l := c.leader(10 * time.Second)
		gone := c.others(l)[0]
		addr := c.addrs[gone]
		c.stop(gone)
		if err := l.Remove(gone); err != nil {
			t.Fatalf("round %d: removing %s: %v", rounds, gone, err)
		}

		newcomer := fmt.Sprintf("node-r%d", rounds)
		c.ids = append(c.ids, newcomer)
		// newcomers started later list it in cluster.tls.peers, as an
		// operator would; the nodes already running learn it from the log
		c.dirs[newcomer], c.addrs[newcomer] = t.TempDir(), addr
		c.start(newcomer)
		if err := l.AddVoter(newcomer, addr, c.identity(newcomer)); err != nil {
			t.Fatalf("round %d: adding %s at %s: %v", rounds, newcomer, addr, err)
		}
		nd := c.nodes[newcomer]
		for caught := time.Now().Add(10 * time.Second); nd.Raft().AppliedIndex() < l.Raft().CommitIndex() && time.Now().Before(caught); {
			time.Sleep(20 * time.Millisecond)
		}
		if err := l.Raft().LeadershipTransferToServer(raft.ServerID(newcomer), raft.ServerAddress(addr)).Error(); err != nil {
			t.Fatalf("round %d: transferring to %s at %s, a removed member's address: %v", rounds, newcomer, addr, err)
		}
		if nl := c.leader(10 * time.Second); nl.cfg.Node.ID != newcomer {
			t.Fatalf("round %d: leader %s after a transfer to %s", rounds, nl.cfg.Node.ID, newcomer)
		}
		rounds++
		if time.Now().After(report) {
			t.Logf("%s left: %d rounds", time.Until(deadline).Round(time.Second), rounds)
			report = time.Now().Add(time.Minute)
		}
	}
	t.Logf("%d rounds", rounds)
}
