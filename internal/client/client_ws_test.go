package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"rabbit-log-writer/internal/queue"
)

type idleQueue struct{ queue.Queue }

func (idleQueue) Next(ctx context.Context) (string, func() error, error) {
	<-ctx.Done()
	return "", nil, ctx.Err()
}

func TestIdlePongAndReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	pong := make(chan string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u := websocket.Upgrader{}
		conn, err := u.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetPongHandler(func(body string) error {
			select {
			case pong <- body:
			case <-ctx.Done():
			}
			return conn.Close()
		})
		conn.SetReadDeadline(time.Now().Add(time.Second))
		if conn.WriteControl(websocket.PingMessage, []byte("idle"), time.Now().Add(time.Second)) == nil {
			conn.NextReader()
		}
	}))
	defer server.Close()
	c := WebSocketClient{Queue: idleQueue{}, MasterURL: "ws" + strings.TrimPrefix(server.URL, "http"), RetryInterval: time.Millisecond}
	stopped := make(chan error, 1)
	go func() { stopped <- c.Run(ctx) }()
	for i := 0; i < 2; i++ {
		select {
		case body := <-pong:
			if body != "idle" {
				t.Fatalf("unexpected pong %q", body)
			}
		case <-ctx.Done():
			t.Fatalf("no pong on connection %d", i+1)
		}
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("client did not stop")
	}
}
