// Package hubtest is what a program that embeds the hub needs for its tests: a
// fake MCP server that uses no network, and a check for goroutines left behind.
package hubtest

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Server is a fake MCP server in memory. It closes with the test. Set it up as
//
//	hub.Server{Name: "fake", URL: s.URL(), Transport: s.Transport()}
type Server struct {
	mcp       *mcp.Server
	transport http.RoundTripper
	authorize func(string) bool
	intercept func(http.ResponseWriter, *http.Request) bool
	done      chan struct{}

	mu       sync.Mutex
	names    []string
	fault    Fault
	faults   int
	requests []*http.Request
}

// ServerOptions is what the fake server offers.
type ServerOptions struct {
	Tools []Tool
	// Authorize, when set, is asked about the bearer token of every request. A
	// false answer is HTTP 401.
	Authorize func(token string) bool
	// Intercept, when set, sees every request first, its body readable. True
	// means it has answered; false leaves the request to the server.
	Intercept func(http.ResponseWriter, *http.Request) bool
}

// Tool is a definition and what a call to it does.
type Tool struct {
	Definition *mcp.Tool       // a nil InputSchema takes any object
	Handler    mcp.ToolHandler // nil echoes the arguments
}

// Fault is what a tool call meets instead of an answer.
type Fault int

// The faults.
const (
	FaultNone   Fault = iota
	FaultHang         // no answer until the test ends
	FaultClose        // the connection closes after the request is read
	FaultReject       // 401 with a challenge
)

// NewServer starts a fake server.
func NewServer(tb testing.TB, o ServerOptions) *Server {
	tb.Helper()
	s := &Server{
		mcp:       mcp.NewServer(&mcp.Implementation{Name: "hubtest", Version: "1"}, nil),
		authorize: o.Authorize,
		intercept: o.Intercept,
		done:      make(chan struct{}),
	}
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.mcp }, nil)
	ts := httptest.NewTestServer(tb, s.serve(handler))
	transport := ts.Client().Transport.(*http.Transport).Clone()
	// A connection kept for reuse would hold goroutines the hub started, which
	// CheckLeaks would report.
	transport.DisableKeepAlives = true
	s.transport = transport
	// Cleanups run last first: this ends the hanging requests before the server
	// waits for them.
	tb.Cleanup(func() {
		close(s.done)
		for ss := range s.mcp.Sessions() {
			_ = ss.Close()
		}
	})
	s.SetTools(o.Tools...)
	return s
}

// URL is the server's MCP endpoint. Only Transport reaches it.
func (s *Server) URL() string { return "http://localhost/mcp" }

// Transport carries requests to the server in memory.
func (s *Server) Transport() http.RoundTripper { return s.transport }

// SetTools replaces the tools and sends tools/list_changed.
func (s *Server) SetTools(tools ...Tool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mcp.RemoveTools(s.names...)
	s.names = nil
	for _, t := range tools {
		def := *t.Definition
		if def.InputSchema == nil {
			def.InputSchema = map[string]any{"type": "object"}
		}
		handler := t.Handler
		if handler == nil {
			handler = echo
		}
		s.mcp.AddTool(&def, handler)
		s.names = append(s.names, def.Name)
	}
}

func echo(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: string(req.Params.Arguments)}}}, nil
}

// Fail makes the next n tool calls meet f.
func (s *Server) Fail(f Fault, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault, s.faults = f, n
}

// Requests returns every request received so far, with its headers.
func (s *Server) Requests() []*http.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*http.Request(nil), s.requests...)
}

func (s *Server) serve(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		isCall := r.Method == http.MethodPost && callsTool(r)
		s.mu.Lock()
		s.requests = append(s.requests, r.Clone(context.Background()))
		fault := FaultNone
		if isCall && s.faults > 0 {
			fault, s.faults = s.fault, s.faults-1
		}
		s.mu.Unlock()
		if s.intercept != nil && s.intercepted(w, r) {
			return
		}

		token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if fault == FaultReject || (s.authorize != nil && !s.authorize(token)) {
			w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch fault {
		case FaultHang:
			select {
			case <-s.done:
			case <-r.Context().Done():
			}
		case FaultClose:
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				_ = conn.Close()
			}
		default:
			next.ServeHTTP(w, r)
		}
	})
}

// intercepted gives Intercept a copy of the body, and the server the whole of it.
func (s *Server) intercepted(w http.ResponseWriter, r *http.Request) bool {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return false
	}
	seen := r.Clone(r.Context())
	seen.Body = io.NopCloser(bytes.NewReader(body))
	r.Body = io.NopCloser(bytes.NewReader(body))
	return s.intercept(w, seen)
}

// callsTool reads the body to see the method, and puts it back.
func callsTool(r *http.Request) bool {
	body, err := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(body))
	var msg struct {
		Method string `json:"method"`
	}
	return err == nil && json.Unmarshal(body, &msg) == nil && msg.Method == "tools/call"
}
