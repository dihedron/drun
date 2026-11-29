package runnable

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/dihedron/drun/pkg/runnable/runnablepb"
	"google.golang.org/grpc"
)

// endedStream delivers one checkpoint request, then ends
type endedStream struct {
	grpc.ClientStream
	sent bool
}

func (s *endedStream) Send(*runnablepb.HostMessage) error { return nil }
func (s *endedStream) Recv() (*runnablepb.RunnableMessage, error) {
	if s.sent {
		return nil, io.EOF
	}
	s.sent = true
	return &runnablepb.RunnableMessage{Msg: &runnablepb.RunnableMessage_Checkpoint{Checkpoint: &runnablepb.CheckpointRequest{Id: 1}}}, nil
}

// blockedHost answers nothing until its context ends
type blockedHost struct{}

func (blockedHost) Checkpoint(ctx context.Context, _ []byte) (uint64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}
func (blockedHost) Status(context.Context, bool, string) error { return nil }
func (blockedHost) Store() Store                               { return nil }

// drun-audit-fixes.md A-3: a request blocked on its context does not keep
// the session open once the stream has ended
func TestSessionEndsWithBlockedRequest(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &pluginSession{stream: &endedStream{}, host: blockedHost{}, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	go s.serve()
	select {
	case <-s.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("the session did not end: it waits for a request it never cancelled")
	}
}
