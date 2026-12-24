package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// startSession opens a passthrough session. Once a list is older than
// pool.SessionListAge, that makes the daemon list the server again and save its
// catalog. It returns the error because a proxy calls it too.
func startSession(t *testing.T, sockPath string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	conn, err := daemon.DialMCP(ctx, daemon.DialMCPOptions{SocketPath: sockPath, Version: Version})
	if err != nil {
		return err
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	sess, err := client.Connect(ctx, &mcp.IOTransport{Reader: io.NopCloser(conn), Writer: conn}, nil)
	if err != nil {
		return err
	}
	t.Cleanup(func() { _ = sess.Close() })
	_, err = sess.ListTools(ctx, nil)
	return err
}

func ageSessionLists() { time.Sleep(pool.SessionListAge + 100*time.Millisecond) }

func storedCatalog(t *testing.T, runtimeDir string) *catalog.Catalog {
	t.Helper()
	cat, err := catalog.Load(config.CatalogPath(filepath.Join(runtimeDir, "cache")))
	require.NoError(t, err)
	return cat
}

func addServer(t *testing.T, args ...string) {
	t.Helper()
	_, stderr, code := invokeRun(context.Background(), append([]string{"add"}, args...))
	require.Equal(t, exitOK, code, "stderr: %s", stderr)
}

func TestSyncKeepsWhatItStoredWhenSessionsStart(t *testing.T) {
	runtimeDir, cfgPath := setupIsolatedEnv(t)
	addServer(t, "a", "--scope", "shared", "--", os.Args[0], e2eMockFlag, "echo")
	sockPath := startInProcessDaemon(t, runtimeDir, cfgPath, Version)
	require.NoError(t, startSession(t, sockPath))
	addServer(t, "b", "--scope", "shared", "--", os.Args[0], e2eMockFlag, "echo", "--tag", "b")
	ageSessionLists()

	// The command reaches the daemon through a proxy, which starts a session
	// before each reload it passes on and another after the sync.
	proxyDir := shortTempDir(t, "mcphub-proxy-*")
	target, err := url.Parse("http://unix")
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sockPath)
		},
	}
	proxy.ModifyResponse = func(res *http.Response) error {
		if res.Request.URL.Path == "/v1/sync" {
			ageSessionLists()
			assert.NoError(t, startSession(t, sockPath))
		}
		return nil
	}
	startStubUnixHTTPServer(t, config.SocketPath(proxyDir), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/reload" {
			assert.NoError(t, startSession(t, sockPath))
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Setenv(config.EnvRuntimeDir, proxyDir)

	stdout, stderr, code := invokeRun(context.Background(), []string{"sync"})
	require.Equal(t, exitOK, code, "stderr: %s", stderr)
	assert.Contains(t, stdout, "b")

	cat := storedCatalog(t, runtimeDir)
	assert.NotEmpty(t, cat.Servers["a"].Tools)
	assert.NotEmpty(t, cat.Servers["b"].Tools, "what the sync stored for b is gone")
}

func TestSessionStartingDuringADaemonSync(t *testing.T) {
	runtimeDir, cfgPath := setupIsolatedEnv(t)
	version := filepath.Join(runtimeDir, "version")
	require.NoError(t, os.WriteFile(version, []byte("v1\n"), 0o600))
	addServer(t, "a", "--scope", "shared", "--", os.Args[0], e2eMockFlag, "m2", "--version-file", version)

	// b holds back the first list it is asked for, which is the sync's.
	listing, release := make(chan struct{}), make(chan struct{})
	var held atomic.Bool
	srv := mcp.NewServer(&mcp.Implementation{Name: "held", Version: "1"}, nil)
	mcp.AddTool(srv, &mcp.Tool{Name: "wait"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{}, nil, nil
	})
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/list" && held.CompareAndSwap(false, true) {
				close(listing)
				<-release
			}
			return next(ctx, method, req)
		}
	})
	upstream := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil))
	t.Cleanup(upstream.Close)
	// The daemon starts after the server, so that it has gone when the server closes.
	sockPath := startInProcessDaemon(t, runtimeDir, cfgPath, Version)
	require.NoError(t, startSession(t, sockPath))

	var once sync.Once
	releaseList := func() { once.Do(func() { close(release) }) }
	t.Cleanup(releaseList)
	addServer(t, "b", "--url", upstream.URL)

	type result struct {
		stderr string
		code   int
	}
	done := make(chan result, 1)
	go func() {
		_, stderr, code := invokeRun(context.Background(), []string{"sync", "b"})
		done <- result{stderr, code}
	}()
	select {
	case <-listing:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the sync did not list b")
	}

	before := storedCatalog(t, runtimeDir).Servers["a"].Tools
	require.NoError(t, os.WriteFile(version, []byte("v2\n"), 0o600))
	ageSessionLists()
	require.NoError(t, startSession(t, sockPath))
	listedBySession := storedCatalog(t, runtimeDir).Servers["a"].Tools
	require.NotEqual(t, hashes(before), hashes(listedBySession), "the session did not list a again")

	releaseList()
	res := <-done
	require.Equal(t, exitOK, res.code, "stderr: %s", res.stderr)

	cat := storedCatalog(t, runtimeDir)
	assert.Equal(t, hashes(listedBySession), hashes(cat.Servers["a"].Tools), "what the session listed is gone")
	assert.NotEmpty(t, cat.Servers["b"].Tools)
}

func hashes(tools []catalog.ToolEntry) string {
	var b strings.Builder
	for _, tool := range tools {
		b.WriteString(tool.Name + "=" + tool.DefinitionHash + "\n")
	}
	return b.String()
}

func TestSyncUnknownServerBesideADaemon(t *testing.T) {
	runtimeDir, cfgPath := setupIsolatedEnv(t)
	_, offline, offlineCode := invokeRun(context.Background(), []string{"sync", "nonexistent"})
	startInProcessDaemon(t, runtimeDir, cfgPath, Version)
	stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "nonexistent"})
	assert.Equal(t, offlineCode, code)
	assert.Equal(t, offline, stderr)
	assert.Empty(t, stdout)
}

func TestSyncGoesOnWithoutADaemonThatDoesNotAnswer(t *testing.T) {
	runtimeDir, _ := setupIsolatedEnv(t)
	addServer(t, "a", "--", os.Args[0], e2eMockFlag, "echo")
	startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	saved := daemonReloadTimeout
	daemonReloadTimeout = 100 * time.Millisecond
	t.Cleanup(func() { daemonReloadTimeout = saved })

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	stdout, stderr, code := invokeRun(ctx, []string{"sync"})
	require.Equal(t, exitOK, code, "stderr: %s", stderr)
	assert.Contains(t, stdout, "a")
	assert.Contains(t, stderr, "daemon reload failed")
	assert.NotEmpty(t, storedCatalog(t, runtimeDir).Servers["a"].Tools)
}

func TestFailedSyncSaysWhoseEnvironmentItRanWith(t *testing.T) {
	runtimeDir, cfgPath := setupIsolatedEnv(t)
	addServer(t, "a", "--", os.Args[0], e2eMockFlag, "echo")
	addServer(t, "broken", "--", filepath.Join(runtimeDir, "no-such-command"))

	_, stderr, code := invokeRun(context.Background(), []string{"sync"})
	require.Equal(t, exitError, code)
	assert.NotContains(t, stderr, daemonEnvironmentNote, "no daemon did this one")

	startInProcessDaemon(t, runtimeDir, cfgPath, Version)
	stdout, stderr, code := invokeRun(context.Background(), []string{"sync", "--json"})
	require.Equal(t, exitError, code)
	assert.Equal(t, daemonEnvironmentNote, stderr)
	assert.True(t, json.Valid([]byte(stdout)), "stdout: %s", stdout)

	_, stderr, code = invokeRun(context.Background(), []string{"sync", "a"})
	require.Equal(t, exitOK, code)
	assert.Empty(t, stderr)
}
