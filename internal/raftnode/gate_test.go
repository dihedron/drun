package raftnode

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/hashicorp/go-msgpack/v2/codec"
	"github.com/hashicorp/raft"
)

// pipeConn is a net.Conn reading from a buffer
type pipeConn struct {
	net.Conn
	closed bool
}

func (c *pipeConn) Close() error { c.closed = true; return nil }

func encodeRequest(t testing.TB, typ uint8, req any) []byte {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteByte(typ)
	if err := codec.NewEncoder(&buf, &codec.MsgpackHandle{}).Encode(req); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func readAll(data []byte) ([]byte, *pipeConn, error) {
	conn := &pipeConn{}
	g := newGate(conn, bufio.NewReader(bytes.NewReader(data)), "b")
	out, err := io.ReadAll(g)
	return out, conn, err
}

var hdrB = raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("b"), Addr: []byte("addr-b")}

// the gate passes honest requests on byte for byte, several in a row
func TestGatePassesRequestsUnchanged(t *testing.T) {
	var stream []byte
	stream = append(stream, encodeRequest(t, rpcRequestVote, &raft.RequestVoteRequest{RPCHeader: hdrB, Term: 3})...)
	stream = append(stream, encodeRequest(t, rpcAppendEntries, &raft.AppendEntriesRequest{RPCHeader: hdrB, Entries: []*raft.Log{{Index: 1, Data: []byte("data")}}})...)
	stream = append(stream, encodeRequest(t, rpcInstallSnapshot, &raft.InstallSnapshotRequest{RPCHeader: hdrB, Size: 5})...)
	stream = append(stream, "12345"...)
	stream = append(stream, encodeRequest(t, rpcTimeoutNow, &raft.TimeoutNowRequest{RPCHeader: hdrB})...)
	out, conn, err := readAll(stream)
	if err != nil || !bytes.Equal(out, stream) || conn.closed {
		t.Fatalf("got %d of %d bytes, error %v, closed %v", len(out), len(stream), err, conn.closed)
	}
}

// the gate stops before the impersonating request: raft sees the honest
// requests before it and nothing of it
func TestGateStopsAtImpersonation(t *testing.T) {
	honest := encodeRequest(t, rpcRequestVote, &raft.RequestVoteRequest{RPCHeader: hdrB, Term: 3})
	forged := encodeRequest(t, rpcRequestVote, &raft.RequestVoteRequest{RPCHeader: raft.RPCHeader{ID: []byte("a")}, Term: 4})
	out, conn, err := readAll(append(bytes.Clone(honest), forged...))
	if !errors.Is(err, errImpersonation) || !bytes.Equal(out, honest) || !conn.closed {
		t.Fatalf("got %d bytes (honest %d), error %v, closed %v", len(out), len(honest), err, conn.closed)
	}
}

// the header's address is not checked (drun-audit-fixes.md A-1): an
// address the receiver thinks another server's passes, as one it does not
// know; the server ID is what the certificate binds
func TestGateIgnoresTheAddress(t *testing.T) {
	for _, addr := range []string{"addr-new", "addr-a"} {
		stream := encodeRequest(t, rpcAppendEntries, &raft.AppendEntriesRequest{RPCHeader: raft.RPCHeader{ID: []byte("b"), Addr: []byte(addr)}})
		out, conn, err := readAll(stream)
		if err != nil || !bytes.Equal(out, stream) || conn.closed {
			t.Fatalf("%s: got %d of %d bytes, error %v, closed %v", addr, len(out), len(stream), err, conn.closed)
		}
	}
}

func FuzzGate(f *testing.F) {
	f.Add(encodeRequest(f, rpcRequestVote, &raft.RequestVoteRequest{RPCHeader: hdrB, Term: 3}))
	f.Add(encodeRequest(f, rpcAppendEntries, &raft.AppendEntriesRequest{RPCHeader: hdrB, Entries: []*raft.Log{{Index: 1, Data: []byte("d")}}}))
	f.Add(encodeRequest(f, rpcInstallSnapshot, &raft.InstallSnapshotRequest{RPCHeader: hdrB, Size: 2}))
	f.Add([]byte{9, 0x80})
	f.Fuzz(func(t *testing.T, data []byte) {
		out, _, _ := readAll(data)
		if !bytes.HasPrefix(data, out) {
			t.Fatal("the gate changed the bytes it passed on")
		}
	})
}
