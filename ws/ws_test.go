package ws

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/easydev-org/agentkit/client"
	"github.com/easydev-org/agentkit/server"
)

// TestAgentOverWebSocket proves the SAME agent and client run over a WebSocket with no protocol
// change: the server accepts a WS, wraps it with ws.Conn, and server.Serve; the client dials a WS and
// wraps it with ws.New. A job runs and a streamed file round-trips over the WebSocket.
func TestAgentOverWebSocket(t *testing.T) {
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	ag := server.New(server.Options{Token: "t", Root: t.TempDir()})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		ag.Serve(Conn(c))
	}))
	defer srv.Close()

	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	wsConn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := client.New(New(wsConn), "t")
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := c.Ping(ctx); err != nil {
		t.Fatalf("ping over ws: %v", err)
	}
	id, err := c.Start(ctx, "echo over-websocket")
	if err != nil {
		t.Fatal(err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(j.Output, "over-websocket") {
		t.Fatalf("output = %q", j.Output)
	}

	// A streamed round trip proves multi-frame messages survive the WS adapter.
	payload := strings.Repeat("websocket-payload\n", 100000) // ~1.8 MiB
	if err := c.Write(ctx, "x.bin", []byte(payload), 0); err != nil {
		t.Fatal(err)
	}
	got, err := c.Read(ctx, "x.bin")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(payload) {
		t.Fatalf("read %d bytes, want %d", len(got), len(payload))
	}
}
