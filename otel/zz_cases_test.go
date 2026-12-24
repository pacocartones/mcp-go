package otel_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/mcptest"
	otelmcp "github.com/mark3labs/mcp-go/otel"
	"github.com/mark3labs/mcp-go/server"
	"github.com/mark3labs/mcp-go/server/servertest"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

type caseSession struct {
	*testSession
	tools     map[string]server.ServerTool
	resources map[string]server.ServerResource
}

func (s *caseSession) GetSessionTools() map[string]server.ServerTool         { return s.tools }
func (s *caseSession) SetSessionTools(v map[string]server.ServerTool)         { s.tools = v }
func (s *caseSession) GetSessionResources() map[string]server.ServerResource  { return s.resources }
func (s *caseSession) SetSessionResources(v map[string]server.ServerResource) { s.resources = v }

func render(t *testing.T, reader *sdkmetric.ManualReader) string {
	rm := collectMetrics(t, reader)
	var out []string
	for _, name := range []string{"mcp.request.calls", "mcp.tool.calls"} {
		sum, ok := findInt64Sum(t, rm, name)
		if !ok {
			continue
		}
		got := map[string]int64{}
		for _, dp := range sum.DataPoints {
			m, _ := attrString(dp.Attributes, attrMethodName)
			n, _ := attrString(dp.Attributes, attrGenAIToolName)
			o, _ := attrString(dp.Attributes, attrOutcome)
			got[strings.TrimSpace(m+n)+"/"+o] += dp.Value
		}
		keys := make([]string, 0, len(got))
		for k := range got {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			out = append(out, fmt.Sprintf("%s{%s}=%d", name, k, got[k]))
		}
	}
	return strings.Join(out, " ")
}

func TestCases(t *testing.T) {
	msg := func(m string) func(*testing.T, *server.MCPServer, *caseSession) {
		return func(t *testing.T, s *server.MCPServer, sess *caseSession) {
			s.HandleMessage(s.WithContext(t.Context(), sess), json.RawMessage(m))
		}
	}
	cases := []struct {
		name string
		do   func(*testing.T, *server.MCPServer, *caseSession)
	}{
		{"tool ok", msg(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo"}}`)},
		{"tool error", msg(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"fail"}}`)},
		{"tools/list", msg(`{"jsonrpc":"2.0","id":0,"method":"tools/list"}`)},
		{"empty string id", msg(`{"jsonrpc":"2.0","id":"","method":"tools/call","params":{"name":"fail"}}`)},
		{"unknown tool", msg(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nope"}}`)},
		{"malformed params", msg(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":7}}`)},
		{"capability off", msg(`{"jsonrpc":"2.0","id":1,"method":"prompts/list"}`)},
		{"unknown method", msg(`{"jsonrpc":"2.0","id":1,"method":"no/such"}`)},
		{"client notification", msg(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)},
		{"null id", msg(`{"jsonrpc":"2.0","id":null,"method":"tools/list"}`)},
		{"drop: SendNotificationToAllClients", func(t *testing.T, s *server.MCPServer, sess *caseSession) {
			s.SendNotificationToAllClients("notifications/message", nil)
		}},
		{"drop: SendNotificationToClient", func(t *testing.T, s *server.MCPServer, sess *caseSession) {
			require.Error(t, s.SendNotificationToClient(s.WithContext(t.Context(), sess), "notifications/progress", nil))
		}},
		{"drop: SendNotificationToSpecificClient", func(t *testing.T, s *server.MCPServer, sess *caseSession) {
			require.Error(t, s.SendNotificationToSpecificClient(sess.id, "notifications/message", nil))
		}},
		{"drop: AddTool list_changed", func(t *testing.T, s *server.MCPServer, sess *caseSession) {
			s.AddTool(mcp.NewTool("later"), nil)
		}},
		{"drop: AddSessionTool", func(t *testing.T, s *server.MCPServer, sess *caseSession) {
			require.NoError(t, s.AddSessionTool(sess.id, mcp.NewTool("mine"), nil))
		}},
		{"drop: DeleteSessionTools", func(t *testing.T, s *server.MCPServer, sess *caseSession) {
			require.NoError(t, s.DeleteSessionTools(sess.id, "mine"))
		}},
		{"drop: AddSessionResource", func(t *testing.T, s *server.MCPServer, sess *caseSession) {
			require.NoError(t, s.AddSessionResource(sess.id, mcp.NewResource("test://r", "r"), nil))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader, meter := newManualMeter(t)
			s := server.NewMCPServer("cases", "1.0",
				server.WithToolCapabilities(true), server.WithResourceCapabilities(true, true), otelmcp.WithServerMetrics(meter))
			s.AddTool(mcp.NewTool("echo"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return mcp.NewToolResultText("ok"), nil
			})
			s.AddTool(mcp.NewTool("fail"), func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return nil, errors.New("no")
			})
			sess := &caseSession{testSession: &testSession{id: "slow", ch: make(chan mcp.JSONRPCNotification)}}
			require.NoError(t, s.RegisterSession(t.Context(), sess))
			tc.do(t, s, sess)
			time.Sleep(200 * time.Millisecond)
			t.Logf("CASE | %s | %s", tc.name, render(t, reader))
		})
	}
}

// One tool call that reports progress in a tight loop, over each real transport.
func TestTransports(t *testing.T) {
	const burst = 5000
	var dropped atomic.Int64
	addBurst := func(s interface {
		AddTool(mcp.Tool, server.ToolHandlerFunc)
	}) {
		s.AddTool(mcp.NewTool("import"), func(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			srv := server.ServerFromContext(ctx)
			for i := range burst {
				err := srv.SendNotificationToClient(ctx, "notifications/progress", map[string]any{"progressToken": "p", "progress": i})
				if errors.Is(err, server.ErrNotificationChannelBlocked) {
					dropped.Add(1)
				}
			}
			return mcp.NewToolResultText("ok"), nil
		})
	}
	call := func(t *testing.T, c *client.Client) {
		req := mcp.CallToolRequest{}
		req.Params.Name = "import"
		_, err := c.CallTool(t.Context(), req)
		require.NoError(t, err)
		time.Sleep(time.Second)
	}
	t.Run("stdio", func(t *testing.T) {
		dropped.Store(0)
		reader, meter := newManualMeter(t)
		s := mcptest.NewUnstartedServer(t)
		s.AddServerOptions(otelmcp.WithServerMetrics(meter))
		addBurst(s)
		require.NoError(t, s.Start(t.Context()))
		call(t, s.Client())
		t.Logf("CASE | stdio burst of %d, dropped %d | %s", burst, dropped.Load(), render(t, reader))
	})
	for _, kind := range []string{"sse", "streamable"} {
		t.Run(kind, func(t *testing.T) {
			dropped.Store(0)
			reader, meter := newManualMeter(t)
			s := server.NewMCPServer("burst", "1.0", otelmcp.WithServerMetrics(meter))
			addBurst(s)
			var c *client.Client
			var ts *httptest.Server
			var err error
			if kind == "sse" {
				ts = servertest.NewTestServer(s)
				c, err = client.NewSSEMCPClient(ts.URL + "/sse")
			} else {
				ts = servertest.NewTestStreamableHTTPServer(s)
				c, err = client.NewStreamableHttpClient(ts.URL)
			}
			require.NoError(t, err)
			t.Cleanup(ts.Close)
			t.Cleanup(func() { _ = c.Close() })
			require.NoError(t, c.Start(t.Context()))
			var init mcp.InitializeRequest
			init.Params.ProtocolVersion = mcp.LATEST_PROTOCOL_VERSION
			_, err = c.Initialize(t.Context(), init)
			require.NoError(t, err)
			call(t, c)
			t.Logf("CASE | %s burst of %d, dropped %d | %s", kind, burst, dropped.Load(), render(t, reader))
		})
	}
}
