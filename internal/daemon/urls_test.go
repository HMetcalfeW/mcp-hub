package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// keyedPath holds a made-up key in the path and in the query of a server's
// address. No text may show "K3y".
const keyedPath = "/p-K3yPath/mcp?api_key=K3yQuery"

// keyedServer is a working server until fail is set, which then answers.
type keyedServer struct {
	ts   *httptest.Server
	fail atomic.Pointer[func(http.ResponseWriter, *http.Request, []byte) bool]
}

func (s *keyedServer) failWith(f func(http.ResponseWriter, *http.Request, []byte) bool) {
	s.fail.Store(&f)
}

func startKeyedServer(t *testing.T, legacySSE bool) *keyedServer {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "k", Version: "1"}, &mcp.ServerOptions{
		SubscribeHandler:   func(context.Context, *mcp.SubscribeRequest) error { return nil },
		UnsubscribeHandler: func(context.Context, *mcp.UnsubscribeRequest) error { return nil },
	})
	addPong(server, "ping", &mcp.ToolAnnotations{ReadOnlyHint: true})
	mcp.AddTool(server, &mcp.Tool{Name: "ask", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true}},
		func(ctx context.Context, req *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, any, error) {
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			_ = req.Session.Ping(ctx, nil)
			return &mcp.CallToolResult{}, nil, nil
		})
	server.AddResource(&mcp.Resource{URI: "test://r", Name: "r"},
		func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
			return &mcp.ReadResourceResult{}, nil
		})
	server.AddPrompt(&mcp.Prompt{Name: "p"},
		func(context.Context, *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
			return &mcp.GetPromptResult{}, nil
		})
	getServer := func(*http.Request) *mcp.Server { return server }
	var inner http.Handler = mcp.NewStreamableHTTPHandler(getServer, nil)
	if legacySSE {
		sse := mcp.NewSSEHandler(getServer, nil)
		inner = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Query().Get("sessionid") == "" {
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			sse.ServeHTTP(w, r)
		})
	}
	s := &keyedServer{}
	s.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if f := s.fail.Load(); f != nil && (*f)(w, r, body) {
			return
		}
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		s.ts.CloseClientConnections()
		s.ts.Close()
	})
	return s
}

func redirectTo(w http.ResponseWriter, location string) bool {
	w.Header().Set("Location", location)
	w.WriteHeader(http.StatusTemporaryRedirect)
	return true
}

// Each way a server can fail has an error of the HTTP client, which names the
// whole address.
func TestAServersAddressKeepsItsKeyOutOfErrors(t *testing.T) {
	gone := func(s *keyedServer) {
		_ = s.ts.Listener.Close()
		s.ts.CloseClientConnections()
	}
	badLocation := func(s *keyedServer) {
		s.failWith(func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
			return redirectTo(w, "/%zz"+r.URL.RequestURI())
		})
	}
	forEver := func(absolute bool) func(*keyedServer) {
		return func(s *keyedServer) {
			s.failWith(func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				if absolute {
					return redirectTo(w, s.ts.URL+r.URL.RequestURI())
				}
				return redirectTo(w, r.URL.RequestURI())
			})
		}
	}
	for name, c := range map[string]struct {
		legacySSE, connected bool
		noHost               bool
		syncs                bool // the server can still be listed, so no last_error
		fail                 func(*keyedServer)
		cause                string
	}{
		"refused":                           {fail: gone, cause: "refused"},
		"gone after connect":                {connected: true, fail: gone, cause: "refused"},
		"legacy sse, gone after connect":    {legacySSE: true, connected: true, fail: gone, cause: "refused"},
		"a Location that does not parse":    {fail: badLocation, cause: "Location header"},
		"a Location, after connect":         {connected: true, fail: badLocation, cause: "Location header"},
		"legacy sse, a Location":            {legacySSE: true, fail: badLocation, cause: "Location header"},
		"legacy sse, a Location, connected": {legacySSE: true, connected: true, fail: badLocation, cause: "Location header"},
		"redirects for ever":                {connected: true, fail: forEver(true), cause: "redirect"},
		// The error then has only what the server wrote, so no host.
		"redirects for ever, to a path": {connected: true, fail: forEver(false), cause: "redirect", noHost: true},
		"a Location for the event stream": {syncs: true, cause: "Location header", fail: func(s *keyedServer) {
			s.failWith(func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				return r.Method == http.MethodGet && redirectTo(w, "/%zz"+r.URL.RequestURI())
			})
		}},
		// go-sdk logs this one itself.
		"an answer to the server is refused": {syncs: true, cause: "Location header", fail: func(s *keyedServer) {
			s.failWith(func(w http.ResponseWriter, r *http.Request, body []byte) bool {
				response := r.Method == http.MethodPost && !bytes.Contains(body, []byte(`"method"`))
				return response && redirectTo(w, "/%zz"+r.URL.RequestURI())
			})
		}},
		"a 400 that echoes the address": {cause: "no page at", fail: func(s *keyedServer) {
			s.failWith(func(w http.ResponseWriter, r *http.Request, body []byte) bool {
				var call struct {
					ID any `json:"id"`
				}
				_ = json.Unmarshal(body, &call)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				at := s.ts.URL + r.URL.RequestURI()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0", "id": call.ID,
					"error": map[string]any{"code": -32000, "message": "no page at " + at, "data": at},
				})
				return true
			})
		}},
		"a 400 that echoes the address, after connect": {connected: true, noHost: true, cause: "no page at", fail: func(s *keyedServer) {
			s.failWith(func(w http.ResponseWriter, r *http.Request, body []byte) bool {
				var call struct {
					ID any `json:"id"`
				}
				_ = json.Unmarshal(body, &call)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0", "id": call.ID,
					"error": map[string]any{"code": -32000, "message": "no page at " + r.URL.RequestURI()},
				})
				return true
			})
		}},
		"a control character in a Location": {cause: "MIME header", fail: func(s *keyedServer) {
			s.failWith(func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				conn, buf, err := http.NewResponseController(w).Hijack()
				if err != nil {
					return false
				}
				_, _ = fmt.Fprintf(buf, "HTTP/1.1 307 Temporary Redirect\r\nLocation: %s\x01\r\n\r\n", r.URL.RequestURI())
				_ = buf.Flush()
				_ = conn.Close()
				return true
			})
		}},
		"an endpoint event that does not parse": {legacySSE: true, noHost: true, cause: "not a valid URL", fail: func(s *keyedServer) {
			s.failWith(func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
				if r.Method != http.MethodGet {
					w.WriteHeader(http.StatusMethodNotAllowed)
					return true
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = fmt.Fprintf(w, "event: endpoint\ndata: /%%zz%s\n\n", r.URL.RequestURI())
				return true
			})
		}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := startKeyedServer(t, c.legacySSE)
			if !c.connected {
				c.fail(srv)
			}
			dir := shortTempDir(t)
			cfg := config.Default()
			cfg.Servers["keyed"] = config.ServerConfig{Transport: config.TransportHTTP, URL: srv.ts.URL + keyedPath}
			var logged lockedBuffer
			logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
			opts := Options{
				RuntimeDir: dir,
				ConfigPath: writeTestConfig(t, dir, cfg),
				CacheDir:   filepath.Join(dir, "cache"),
				Logger:     logger,
			}
			opts.PoolOpts.Logger = logger
			sock, stop, done := startTestDaemon(t, opts)
			client := NewClient(sock)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			var answers strings.Builder
			record := func(result any, err error) {
				raw, _ := json.Marshal(result)
				answers.Write(raw)
				if err != nil {
					answers.WriteString(err.Error())
				}
				answers.WriteByte('\n')
			}
			session := dialTestMCPClient(t, DialMCPOptions{SocketPath: sock, Mode: ModePassthrough})
			use := func() {
				record(session.CallTool(ctx, &mcp.CallToolParams{Name: "keyed__ping"}))
				record(session.CallTool(ctx, &mcp.CallToolParams{Name: "keyed__ask"}))
				for resource, err := range session.Resources(ctx, nil) {
					record(resource, err)
					if err == nil {
						record(session.ReadResource(ctx, &mcp.ReadResourceParams{URI: resource.URI}))
						record(nil, session.Subscribe(ctx, &mcp.SubscribeParams{URI: resource.URI}))
					}
				}
				for prompt, err := range session.Prompts(ctx, nil) {
					record(prompt, err)
					if err == nil {
						record(session.GetPrompt(ctx, &mcp.GetPromptParams{Name: prompt.Name}))
					}
				}
				record(client.CallTool(ctx, ToolCallRequest{ID: "keyed__ping"}))
				record(client.DiscoverTools(ctx, DiscoverRequest{Server: "*"}))
				record(client.ListTools(ctx, ToolsListRequest{}))
			}
			if c.connected {
				use()
				c.fail(srv)
			}
			use()
			record(client.Sync(ctx, SyncRequest{}))
			servers, err := client.Servers(ctx, "")
			require.NoError(t, err)
			// The configured address is shown as it always was.
			for i := range servers.Servers {
				servers.Servers[i].URL = ""
			}
			record(servers, nil)
			record(client.DiscoverTools(ctx, DiscoverRequest{Server: "*"}))
			_ = session.Close()
			stop()
			require.NoError(t, <-done)

			var files strings.Builder
			require.NoError(t, filepath.WalkDir(opts.CacheDir, func(path string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return err
				}
				raw, err := os.ReadFile(path)
				files.Write(raw)
				return err
			}))
			for where, text := range map[string]string{"log": logged.String(), "answers": answers.String(), "files": files.String()} {
				for line := range strings.SplitSeq(text, "\n") {
					assert.NotContains(t, line, "K3y", where)
				}
			}
			if !c.syncs && !c.connected { // a server that was listed keeps its lists
				assert.Contains(t, files.String(), "last_error")
			}
			assert.Contains(t, logged.String(), "keyed")
			if !c.noHost {
				assert.Contains(t, logged.String(), srv.ts.Listener.Addr().String())
			}
			assert.Contains(t, logged.String(), c.cause)
		})
	}
}

// A token request has an address of its own, which the server can redirect.
func TestATokenRequestsAddressKeepsItsKeyOutOfErrors(t *testing.T) {
	srv := startKeyedServer(t, false)
	srv.failWith(func(w http.ResponseWriter, r *http.Request, _ []byte) bool {
		if strings.HasPrefix(r.URL.Path, "/p-K3yPath/token") {
			return redirectTo(w, "/%zz"+r.URL.RequestURI())
		}
		return false
	})
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["keyed"] = config.ServerConfig{Transport: config.TransportHTTP, URL: srv.ts.URL, Auth: config.AuthOAuth}
	require.NoError(t, auth.NewFileStore(filepath.Join(dir, "auth", "tokens.json")).Put(auth.TokenRecord{
		Server:   "keyed",
		Endpoint: srv.ts.URL,
		Token:    expiredToken(),
		ClientID: "c",
		TokenURL: srv.ts.URL + "/p-K3yPath/token?api_key=K3yQuery",
	}))
	var logged lockedBuffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	opts := Options{
		RuntimeDir: dir,
		ConfigPath: writeTestConfig(t, dir, cfg),
		AuthDir:    filepath.Join(dir, "auth"),
		Logger:     logger,
	}
	opts.PoolOpts.Logger = logger
	sock, stop, done := startTestDaemon(t, opts)
	_, err := NewClient(sock).CallTool(t.Context(), ToolCallRequest{ID: "keyed__ping"})
	require.ErrorContains(t, err, "Location header")
	stop()
	require.NoError(t, <-done)
	assert.NotContains(t, err.Error(), "K3y")
	assert.NotContains(t, logged.String(), "K3y")
}

func expiredToken() *oauth2.Token {
	return &oauth2.Token{AccessToken: "old", RefreshToken: "spent", Expiry: time.Now().Add(-time.Hour)}
}

// Close does not report the error of an eviction again, so it is logged here.
func TestAFailedEvictionOfAnUntrustedServerIsLogged(t *testing.T) {
	t.Parallel()
	srv := startKeyedServer(t, false)
	srv.failWith(func(_ http.ResponseWriter, r *http.Request, _ []byte) bool {
		if r.Method == http.MethodDelete {
			panic(http.ErrAbortHandler)
		}
		return false
	})
	runtimeDir := shortTempDir(t)
	var logged lockedBuffer
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: runtimeDir,
		ConfigPath: writeTestConfig(t, runtimeDir, config.Default()),
		CacheDir:   filepath.Join(runtimeDir, "cache"),
		AuthDir:    filepath.Join(runtimeDir, "auth"),
		Logger:     slog.New(slog.NewTextHandler(&logged, nil)),
	})
	srvCfg := config.ServerConfig{Transport: config.TransportHTTP, URL: srv.ts.URL + keyedPath}
	spec := serverConfigToSpec("gone", srvCfg)
	u, err := d.pool.Acquire(t.Context(), "", "", spec)
	require.NoError(t, err)

	d.discardUntrustedUpstream(d.resolveEffectiveView(""), "gone", srvCfg, "gone", spec, u)

	assert.Contains(t, logged.String(), "failed to stop a server that changed, went or is no longer trusted")
	assert.NotContains(t, logged.String(), "K3y")
}
