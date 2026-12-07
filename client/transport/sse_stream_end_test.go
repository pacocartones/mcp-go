package transport

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mark3labs/mcp-go/mcp"
)

// TestSSE_SendRequestFailsWhenStreamEnds verifies a request does not wait out
// its response timeout once the server ends the SSE stream: responses can
// only arrive on that stream.
func TestSSE_SendRequestFailsWhenStreamEnds(t *testing.T) {
	tests := []struct {
		name string
		// pending ends the stream while the request waits for its response;
		// otherwise the stream ends before the request is sent.
		pending bool
	}{
		{name: "pending request", pending: true},
		{name: "request after the stream ended"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			endStream := make(chan struct{})
			var endOnce sync.Once
			end := func() { endOnce.Do(func() { close(endStream) }) }

			var server *httptest.Server
			server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					if tt.pending {
						end()
					}
					w.WriteHeader(http.StatusAccepted)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				fmt.Fprintf(w, "event: endpoint\ndata: %s/message\n\n", server.URL)
				w.(http.Flusher).Flush()
				select {
				case <-endStream:
				case <-r.Context().Done():
				}
			}))
			defer server.Close()

			transport, err := NewSSE(server.URL, WithResponseTimeout(30*time.Second))
			require.NoError(t, err)
			defer transport.Close()
			lost := make(chan struct{})
			var lostOnce sync.Once
			transport.SetConnectionLostHandler(func(error) { lostOnce.Do(func() { close(lost) }) })
			require.NoError(t, transport.Start(t.Context()))

			if !tt.pending {
				end()
				select {
				case <-lost:
				case <-time.After(2 * time.Second):
					t.Fatal("the transport did not notice the end of the stream")
				}
			}

			errCh := make(chan error, 1)
			go func() {
				_, err := transport.SendRequest(t.Context(), JSONRPCRequest{
					JSONRPC: "2.0",
					ID:      mcp.NewRequestId(int64(1)),
					Method:  "ping",
				})
				errCh <- err
			}()
			select {
			case err := <-errCh:
				require.Error(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("SendRequest kept waiting for a response after the SSE stream ended")
			}
		})
	}
}
