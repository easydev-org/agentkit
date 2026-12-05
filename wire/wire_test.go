package wire

import (
	"bufio"
	"bytes"
	"errors"
	"testing"

	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

func TestRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	in := &agentkitpb.Frame{Id: 7, Msg: &agentkitpb.Frame_Req{Req: &agentkitpb.Request{
		Auth: "x", Op: &agentkitpb.Request_Ping{Ping: &agentkitpb.PingRequest{}}}}}
	if err := Write(&buf, in); err != nil {
		t.Fatal(err)
	}
	out, err := Read(bufio.NewReader(&buf))
	if err != nil {
		t.Fatal(err)
	}
	if out.GetId() != 7 || out.GetReq().GetAuth() != "x" || out.GetReq().GetPing() == nil {
		t.Fatalf("round trip mismatch: %+v", out)
	}
}

func TestZeroLengthIsBadFrame(t *testing.T) {
	_, err := Read(bufio.NewReader(bytes.NewReader([]byte{0})))
	if !errors.Is(err, ErrBadFrame) {
		t.Fatalf("err = %v, want ErrBadFrame", err)
	}
}

func TestTruncatedBodyIsBadFrame(t *testing.T) {
	_, err := Read(bufio.NewReader(bytes.NewReader([]byte{5, 1, 2})))
	if !errors.Is(err, ErrBadFrame) {
		t.Fatalf("err = %v, want ErrBadFrame", err)
	}
}
