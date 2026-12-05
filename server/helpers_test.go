package server

import (
	"context"
	"net"
	"testing"

	"github.com/easydev-org/agentkit/client"
)

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func serveLoop(ag *Agent, ln net.Listener) {
	for {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		go ag.Serve(wireConn(nc))
	}
}

func dial(t *testing.T, addr, token string) *client.Client {
	t.Helper()
	c, err := client.Dial(context.Background(), addr, token)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
