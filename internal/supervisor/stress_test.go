package supervisor

import (
	"context"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/dihedron/drun/pkg/runnable"
	"github.com/hashicorp/raft"
)

// TestStress runs a cluster under random faults for DRUN_STRESS (a
// duration: "make stress", "make soak"): partitions and heals of random
// nodes, planned handovers, and a runnable that fails at random. The
// tracker checks throughout that no two incarnations act at once, that
// epochs increase and that no acknowledged checkpoint is lost. With the
// audit's conditions (drun-audit-fixes.md): a hold that lands during a
// takeover delay releases the epoch it interrupted (A-2), and reading the
// peers never waits for the FSM (A-4).
func TestStress(t *testing.T) {
	d, err := time.ParseDuration(os.Getenv("DRUN_STRESS"))
	if err != nil {
		t.Skip("set DRUN_STRESS to a duration to run")
	}
	c := newCluster(t, 3, testSpec(behaviour{Mode: "flaky", Store: true}, func(s *Spec) { s.Restart.HandoverAfter = 4 }))
	c.leader(5 * time.Second)
	ctx, stopProbe := context.WithCancel(context.Background())
	defer stopProbe()
	go c.probePeers(ctx)
	deadline := time.Now().Add(d)
	report := time.Now().Add(time.Minute)
	var faults int
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(200+rand.IntN(800)) * time.Millisecond) //nolint:gosec // test faults
		switch rand.IntN(4) {                                            //nolint:gosec // test faults
		case 0:
			n := c.nodes[rand.IntN(len(c.nodes))] //nolint:gosec // test faults
			c.isolate(n)
			time.Sleep(time.Duration(500+rand.IntN(1500)) * time.Millisecond) //nolint:gosec // test faults
			c.heal()
		case 1:
			for _, n := range c.nodes {
				if n.raft.State().String() == "Leader" {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					_ = n.sup.Handover(ctx, "")
					cancel()
				}
			}
		case 2:
			c.holdDuringDelay()
		default:
			// let it run
		}
		faults++
		c.tr.check(t)
		if t.Failed() {
			return
		}
		if time.Now().After(report) {
			t.Logf("%s left: %d faults, %d incarnations", time.Until(deadline).Round(time.Second), faults, len(c.tr.startsOf("ticker")))
			report = time.Now().Add(time.Minute)
		}
	}
	c.heal()
	t.Logf("%d faults, %d incarnations", faults, len(c.tr.startsOf("ticker")))
}

// holdDuringDelay isolates the leader and holds the runnable on its
// successor while it waits out the takeover delay: the epoch it committed
// must end up released (A-2)
func (c *cluster) holdDuringDelay() {
	old := c.leaderNow()
	if old == nil {
		return
	}
	c.isolate(old)
	defer c.heal()
	var nl *tnode
	var epoch uint64
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline) && epoch == 0; time.Sleep(10 * time.Millisecond) {
		// waiting with an epoch: the takeover delay, not a back-off
		if nl = c.leaderNow(c.others(old)...); nl != nil {
			if v := nl.sup.Views()[0]; v.State == StateWaiting {
				epoch = v.Epoch
			}
		}
	}
	if epoch == 0 {
		return // a released predecessor, or no election in time: nothing to hold
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := nl.sup.Hold(ctx, "ticker"); err != nil {
		return // leadership moved meanwhile
	}
	defer nl.sup.Resume("ticker")
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		r := c.runnableState(nl)
		if r.GetCurrent().GetEpoch() > epoch || r.GetCurrent().GetEpoch() == epoch && r.GetReleased() {
			return
		}
		if nl.raft.State() != raft.Leader {
			return // the release may not have committed: not this check's case
		}
	}
	c.tr.report("epoch %d held during its takeover delay on %s was not released", epoch, nl.id)
}

// leaderNow is the one leader among nodes (all if none given), or nil
func (c *cluster) leaderNow(among ...*tnode) *tnode {
	if len(among) == 0 {
		among = c.nodes
	}
	var l *tnode
	for _, n := range among {
		if n.raft.State() == raft.Leader {
			if l != nil {
				return nil
			}
			l = n
		}
	}
	return l
}

// probePeers reads every node's peers until ctx ends: a read that waits
// for an apply or a restore is a violation (A-4)
func (c *cluster) probePeers(ctx context.Context) {
	for ctx.Err() == nil {
		for _, n := range c.nodes {
			t0 := time.Now()
			n.fsm.Peers()
			if took := time.Since(t0); took > 100*time.Millisecond {
				c.tr.report("reading %s's peers took %s", n.id, took)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// report records a violation found outside the tracker's own callbacks
func (tr *tracker) report(format string, args ...any) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.violate(format, args...)
}

// the tracker itself sees what it must
func TestTrackerSeesViolations(t *testing.T) {
	tr := newTracker()
	a := runnable.Incarnation{Runnable: "r", Node: "n1", Epoch: 2}
	b := runnable.Incarnation{Runnable: "r", Node: "n2", Epoch: 1, Checkpoint: &runnable.Checkpoint{Data: make([]byte, 8)}}
	tr.begin(a)
	tr.ack("r", 5)
	tr.begin(b) // overlaps, older epoch, lost checkpoint
	if len(tr.violations) != 3 {
		t.Fatalf("violations %v, want overlap, epoch and checkpoint", tr.violations)
	}
}
