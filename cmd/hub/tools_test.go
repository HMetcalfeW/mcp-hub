package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/resultcache"
)

type stubDaemonHandlers struct {
	mu           sync.Mutex
	lastDiscover daemon.DiscoverRequest
	lastCall     daemon.ToolCallRequest
	lastResult   string
	lastQuery    string

	onDiscover func(req daemon.DiscoverRequest) (int, any)
	onCall     func(req daemon.ToolCallRequest) (int, any)
	onResult   func(id string, q map[string]string) (int, any)
}

func startToolsStubDaemon(t *testing.T, runtimeDir string, h *stubDaemonHandlers) {
	t.Helper()
	startStubUnixHTTPServer(t, config.SocketPath(runtimeDir), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/v1/health" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(daemon.HealthResponse{
				Status:  "ok",
				Version: Version,
				PID:     os.Getpid(),
			})
		case r.URL.Path == "/v1/tools/discover" && r.Method == http.MethodPost:
			var req daemon.DiscoverRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			h.mu.Lock()
			h.lastDiscover = req
			h.mu.Unlock()
			status, payload := http.StatusOK, any(catalog.SearchResponse{})
			if h.onDiscover != nil {
				status, payload = h.onDiscover(req)
			}
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(payload)
		case r.URL.Path == "/v1/tools/call" && r.Method == http.MethodPost:
			var req daemon.ToolCallRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			h.mu.Lock()
			h.lastCall = req
			h.mu.Unlock()
			status, payload := http.StatusOK, any(daemon.ToolCallResponse{})
			if h.onCall != nil {
				status, payload = h.onCall(req)
			}
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(payload)
		case strings.HasPrefix(r.URL.Path, "/v1/results/") && r.Method == http.MethodGet:
			id := strings.TrimPrefix(r.URL.Path, "/v1/results/")
			q := make(map[string]string, len(r.URL.Query()))
			for k, vals := range r.URL.Query() {
				if len(vals) > 0 {
					q[k] = vals[0]
				}
			}
			h.mu.Lock()
			h.lastResult = id
			h.lastQuery = r.URL.RawQuery
			h.mu.Unlock()
			status, payload := http.StatusOK, any(resultcache.SliceResult{})
			if h.onResult != nil {
				status, payload = h.onResult(id, q)
			}
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(payload)
		default:
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(daemon.ErrorResponse{Error: "not found"})
		}
	}))
}

func TestRunDiscover(t *testing.T) {
	t.Run("positive queries, server listing, limits, profile, and json", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		stubs := &stubDaemonHandlers{
			onDiscover: func(req daemon.DiscoverRequest) (int, any) {
				if req.Server == "*" && req.Query == "" {
					return http.StatusOK, catalog.SearchResponse{
						Servers: []catalog.ServerSummary{
							{Name: "docs", Status: catalog.StatusIndexed, ToolCount: 4, Tags: []string{"ref", "docs"}},
							{Name: "linear", Status: catalog.StatusAuthRequired, LastError: "run hub login linear\nnow"},
							{Name: "bare", Status: catalog.StatusUnindexed},
						},
					}
				}
				if req.Query == "empty" {
					return http.StatusOK, catalog.SearchResponse{}
				}
				return http.StatusOK, catalog.SearchResponse{
					Servers: []catalog.ServerSummary{
						{Name: "github", Status: catalog.StatusIndexed, ToolCount: 3},
					},
					Matches: []catalog.ToolMatch{
						{
							ID:        "github__list_prs",
							Server:    "github",
							Name:      "list_prs",
							Tier:      guard.TierRead,
							Signature: "github__list_prs(owner: str, repo: str, state?: str) [read]",
							Summary:   "List pull requests\nfor a repository",
						},
						{
							ID:        "github__merge_pr",
							Server:    "github",
							Name:      "merge_pr",
							Tier:      guard.TierWrite,
							Signature: "github__merge_pr() [write]",
							Summary:   "Merge PR",
						},
					},
					TotalMatches: 5,
				}
			},
		}
		startToolsStubDaemon(t, runtimeDir, stubs)

		// Multi-word positional query + --profile + --limit + footer + non-duplicated ID/tier.
		stdout, stderr, code := invokeRun(context.Background(), []string{
			"discover", "list", "pull", "requests", "--server", "github", "--profile", "work", "--limit", "2",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Equal(t, "list pull requests", stubs.lastDiscover.Query)
		assert.Equal(t, "github", stubs.lastDiscover.Server)
		assert.Equal(t, "work", stubs.lastDiscover.Profile)
		assert.Equal(t, 2, stubs.lastDiscover.Limit)
		assert.NotEmpty(t, stubs.lastDiscover.Cwd)

		lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
		require.Len(t, lines, 3)
		assert.Equal(t, 1, strings.Count(lines[0], "github__list_prs"), "ID must not be duplicated in discover row")
		assert.Equal(t, 1, strings.Count(lines[0], "[read]"), "tier must not be duplicated in discover row")
		assert.Contains(t, lines[0], "(owner: str, repo: str, state?: str)")
		assert.Contains(t, lines[0], "List pull requests for a repository")
		assert.Contains(t, lines[1], "github__merge_pr")
		assert.Contains(t, lines[1], "[write]")
		assert.Contains(t, lines[1], "()")
		assert.Equal(t, "showing 2 of 5 matches (use --limit to see more)", lines[2])

		// --server "*" prints SERVER/STATUS/TOOLS/TAGS/ERROR table.
		stdout, stderr, code = invokeRun(context.Background(), []string{"discover", "--server", "*"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "SERVER")
		assert.Contains(t, stdout, "STATUS")
		assert.Contains(t, stdout, "TOOLS")
		assert.Contains(t, stdout, "TAGS")
		assert.Contains(t, stdout, "ERROR")
		assert.Contains(t, stdout, "docs")
		assert.Contains(t, stdout, "ref,docs")
		assert.Contains(t, stdout, "linear")
		assert.Contains(t, stdout, "auth_required")
		assert.Contains(t, stdout, "run hub login linear now")

		// --server "*" combined with a query renders servers table AND tool matches.
		stdout, stderr, code = invokeRun(context.Background(), []string{"discover", "--server", "*", "prs"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Contains(t, stdout, "SERVER")
		assert.Contains(t, stdout, "github__list_prs")

		// Empty matches prints "no matching tools".
		stdout, stderr, code = invokeRun(context.Background(), []string{"discover", "empty"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Equal(t, "no matching tools\n", stdout)

		// --json returns SearchResponse.
		stdout, stderr, code = invokeRun(context.Background(), []string{"discover", "prs", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		var decoded catalog.SearchResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &decoded))
		assert.Len(t, decoded.Matches, 2)
		assert.Equal(t, 5, decoded.TotalMatches)
	})

	t.Run("server star empty list and signature extraction edge cases", func(t *testing.T) {
		var buf bytes.Buffer
		require.NoError(t, writeDiscoverServersTable(&buf, nil))
		assert.Equal(t, "no servers configured\n", buf.String())

		assert.Equal(t, "()", extractSignatureParams(catalog.ToolMatch{}))
		assert.Equal(t, "(x: int)", extractSignatureParams(catalog.ToolMatch{
			ID:        "a__b",
			Tier:      guard.TierWrite,
			Signature: "other(x: int) [read]",
		}))
		assert.Equal(t, "()", extractSignatureParams(catalog.ToolMatch{
			ID:        "a__b",
			Tier:      guard.TierRead,
			Signature: "a__b [read]",
		}))
	})

	t.Run("negative flags, daemon errors, and write errors", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		stubs := &stubDaemonHandlers{
			onDiscover: func(_ daemon.DiscoverRequest) (int, any) {
				return http.StatusInternalServerError, daemon.ErrorResponse{Error: "catalog failure"}
			},
		}
		startToolsStubDaemon(t, runtimeDir, stubs)

		tests := []struct {
			name          string
			args          []string
			wantCode      int
			wantStderrSub string
		}{
			{
				name:          "negative limit",
				args:          []string{"discover", "--limit", "-1"},
				wantCode:      exitUsage,
				wantStderrSub: "--limit must be >= 0",
			},
			{
				name:          "unknown flag",
				args:          []string{"discover", "--bogus"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:          "daemon API error",
				args:          []string{"discover", "foo"},
				wantCode:      exitError,
				wantStderrSub: "catalog failure",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, stdout)
				assert.Contains(t, stderr, tc.wantStderrSub)
			})
		}

		// Stdout write errors exit 1.
		stubs.onDiscover = func(_ daemon.DiscoverRequest) (int, any) {
			return http.StatusOK, catalog.SearchResponse{
				Servers: []catalog.ServerSummary{{Name: "s", Status: catalog.StatusIndexed}},
				Matches: []catalog.ToolMatch{{ID: "s__t", Tier: guard.TierRead, Signature: "s__t() [read]"}},
			}
		}
		for _, args := range [][]string{
			{"discover", "t"},
			{"discover", "t", "--json"},
			{"discover", "--server", "*"},
		} {
			var errBuf bytes.Buffer
			code := run(context.Background(), args, appIO{
				stdin:  strings.NewReader(""),
				stdout: failWriter{err: errors.New("broken pipe")},
				stderr: &errBuf,
			})
			assert.Equal(t, exitError, code)
			assert.Contains(t, errBuf.String(), "broken pipe")
		}
	})
}

func TestRunSchema(t *testing.T) {
	t.Run("positive canonical and dotted schema text and json output", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		falseVal := false
		trueVal := true
		toolDetail := catalog.ToolDetail{
			ID:          "docs__search",
			Server:      "docs",
			Name:        "search",
			Tier:        guard.TierRead,
			Signature:   "docs__search(query: str) [read]",
			Description: "Search documentation pages.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"query": map[string]any{"type": "string"},
				},
				"required": []string{"query"},
			},
			OutputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"hits": map[string]any{"type": "array"},
				},
			},
			Annotations: &mcp.ToolAnnotations{
				Title:           "Search Docs",
				ReadOnlyHint:    true,
				IdempotentHint:  true,
				DestructiveHint: &falseVal,
				OpenWorldHint:   &trueVal,
			},
			DefinitionHash: strings.Repeat("a", 64),
		}

		stubs := &stubDaemonHandlers{
			onDiscover: func(req daemon.DiscoverRequest) (int, any) {
				if len(req.IDs) == 1 && (req.IDs[0] == "docs__search" || req.IDs[0] == "docs.search") {
					return http.StatusOK, catalog.SearchResponse{
						Servers: []catalog.ServerSummary{{Name: "docs", Status: catalog.StatusIndexed, ToolCount: 1}},
						Tools:   []catalog.ToolDetail{toolDetail},
					}
				}
				return http.StatusOK, catalog.SearchResponse{NotFound: req.IDs}
			},
		}
		startToolsStubDaemon(t, runtimeDir, stubs)

		stdout, stderr, code := invokeRun(context.Background(), []string{"schema", "docs__search", "--profile", "dev"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Equal(t, "*", stubs.lastDiscover.Server)
		assert.Equal(t, []string{"docs__search"}, stubs.lastDiscover.IDs)
		assert.Equal(t, "dev", stubs.lastDiscover.Profile)
		assert.Contains(t, stdout, "ID: docs__search")
		assert.Contains(t, stdout, "Server: docs")
		assert.Contains(t, stdout, "Tier: read")
		assert.Contains(t, stdout, "Hash: "+strings.Repeat("a", 64))
		assert.Contains(t, stdout, "Description: Search documentation pages.")
		assert.Contains(t, stdout, `Annotations: title="Search Docs", readOnlyHint=true, idempotentHint=true, destructiveHint=false, openWorldHint=true`)
		assert.Contains(t, stdout, "Input Schema:")
		assert.Contains(t, stdout, `"query"`)
		assert.Contains(t, stdout, "Output Schema:")
		assert.Contains(t, stdout, `"hits"`)

		// Dotted shorthand + --json encodes single ToolDetail object.
		stdout, stderr, code = invokeRun(context.Background(), []string{"schema", "docs.search", "--json"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		var decoded catalog.ToolDetail
		require.NoError(t, json.Unmarshal([]byte(stdout), &decoded))
		assert.Equal(t, "docs__search", decoded.ID)
		assert.Equal(t, strings.Repeat("a", 64), decoded.DefinitionHash)
	})

	t.Run("negative cases: usage, auth_required, untrusted, sync error, not found, write error", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		stubs := &stubDaemonHandlers{
			onDiscover: func(req daemon.DiscoverRequest) (int, any) {
				if len(req.IDs) > 0 && req.IDs[0] == "api__boom" {
					return http.StatusInternalServerError, daemon.ErrorResponse{Error: "discover failed"}
				}
				return http.StatusOK, catalog.SearchResponse{
					Servers: []catalog.ServerSummary{
						{Name: "linear", Status: catalog.StatusAuthRequired, LastError: `authentication required for "linear"; run hub login linear`},
						{Name: "linear-bare", Status: catalog.StatusAuthRequired},
						{Name: "repo-srv", Status: catalog.StatusUntrusted, LastError: "untrusted repo config; run 'hub trust'"},
						{Name: "repo-bare", Status: catalog.StatusUntrusted},
						{Name: "broken", Status: catalog.StatusError, LastError: "exec failed"},
						{Name: "broken-bare", Status: catalog.StatusError},
						{Name: "docs", Status: catalog.StatusIndexed, ToolCount: 1},
					},
					NotFound: req.IDs,
				}
			},
		}
		startToolsStubDaemon(t, runtimeDir, stubs)

		tests := []struct {
			name          string
			args          []string
			wantCode      int
			wantStderrSub string
		}{
			{
				name:          "missing tool id",
				args:          []string{"schema"},
				wantCode:      exitUsage,
				wantStderrSub: "tool ID is required",
			},
			{
				name:          "extra positional",
				args:          []string{"schema", "a__b", "extra"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "extra"`,
			},
			{
				name:          "blank tool id",
				args:          []string{"schema", "   "},
				wantCode:      exitUsage,
				wantStderrSub: "must not be empty",
			},
			{
				name:          "unknown flag",
				args:          []string{"schema", "--bad", "a__b"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:          "auth_required with LastError",
				args:          []string{"schema", "linear__issues"},
				wantCode:      exitError,
				wantStderrSub: "hub login linear",
			},
			{
				name:          "auth_required fallback without LastError",
				args:          []string{"schema", "linear-bare.issues"},
				wantCode:      exitError,
				wantStderrSub: "hub login linear-bare",
			},
			{
				name:          "untrusted server with dotted id",
				args:          []string{"schema", "repo-srv.echo"},
				wantCode:      exitError,
				wantStderrSub: "hub trust",
			},
			{
				name:          "untrusted fallback without LastError",
				args:          []string{"schema", "repo-bare__echo"},
				wantCode:      exitError,
				wantStderrSub: "hub trust",
			},
			{
				name:          "errored server",
				args:          []string{"schema", "broken__op"},
				wantCode:      exitError,
				wantStderrSub: "exec failed",
			},
			{
				name:          "errored server fallback without LastError",
				args:          []string{"schema", "broken-bare__op"},
				wantCode:      exitError,
				wantStderrSub: "is in error state",
			},
			{
				name:          "missing tool on indexed server",
				args:          []string{"schema", "docs__missing"},
				wantCode:      exitError,
				wantStderrSub: `tool "docs__missing" not found`,
			},
			{
				name:          "unknown server tool",
				args:          []string{"schema", "ghost__op"},
				wantCode:      exitError,
				wantStderrSub: `tool "ghost__op" not found`,
			},
			{
				name:          "daemon API error",
				args:          []string{"schema", "api__boom"},
				wantCode:      exitError,
				wantStderrSub: "discover failed",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, stdout)
				assert.Contains(t, stderr, tc.wantStderrSub)
			})
		}

		// Write failures return exit 1.
		stubs.onDiscover = func(_ daemon.DiscoverRequest) (int, any) {
			return http.StatusOK, catalog.SearchResponse{
				Tools: []catalog.ToolDetail{{ID: "docs__t", Server: "docs", Name: "t", Tier: guard.TierRead}},
			}
		}
		for _, args := range [][]string{{"schema", "docs__t"}, {"schema", "docs__t", "--json"}} {
			var errBuf bytes.Buffer
			code := run(context.Background(), args, appIO{
				stdin:  strings.NewReader(""),
				stdout: failWriter{err: errors.New("broken stdout")},
				stderr: &errBuf,
			})
			assert.Equal(t, exitError, code)
			assert.Contains(t, errBuf.String(), "broken stdout")
		}
	})
}

func TestRunCall(t *testing.T) {
	t.Run("args building, coercion, precedence, stdin args-file, multimodal, overflow, and result slicing", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		stubs := &stubDaemonHandlers{
			onCall: func(req daemon.ToolCallRequest) (int, any) {
				switch req.ID {
				case "srv__multimodal":
					return http.StatusOK, daemon.ToolCallResponse{
						ToolID: "srv__multimodal",
						Tier:   "read",
						Content: []any{
							map[string]any{"type": "text", "text": "hello world"},
							map[string]any{"type": "image", "mimeType": "image/png", "data": "QUJD"},
							map[string]any{"type": "audio", "mimeType": "audio/wav", "data": "MTIzNA=="},
							map[string]any{"type": "resource_link", "name": "spec", "uri": "file:///spec.md"},
							map[string]any{"type": "resource", "resource": map[string]any{"uri": "file:///a.txt", "text": "inline-res"}},
							map[string]any{"type": "resource", "resource": map[string]any{"uri": "file:///b.bin", "blob": "AQID"}},
							map[string]any{"type": "custom", "k": "v"},
						},
					}
				case "srv__noted":
					return http.StatusOK, daemon.ToolCallResponse{
						ToolID:       "srv__noted",
						Tier:         "read",
						Content:      []any{map[string]any{"type": "text", "text": `{"ok":true}`}},
						ArgumentNote: "the note",
					}
				case "srv__structured":
					return http.StatusOK, daemon.ToolCallResponse{
						ToolID:            "srv__structured",
						Tier:              "read",
						StructuredContent: map[string]any{"ok": true, "count": 3},
					}
				case "srv__overflow":
					return http.StatusOK, daemon.ToolCallResponse{
						ToolID:   "srv__overflow",
						Tier:     "read",
						ResultID: "res_abc123",
						Content: []any{
							map[string]any{
								"type": "text",
								"text": "preview: https://api.example.com/items?offset=0 call_read(result_id=\"other\", offset=7)\n" +
									"Use call_read(result_id=\"res_abc123\", select=\"<jq>\") or call_read(result_id=\"res_abc123\", offset=16384, max_bytes=16384) to inspect.",
							},
						},
					}
				default:
					return http.StatusOK, daemon.ToolCallResponse{
						ToolID: req.ID,
						Tier:   "read",
						Content: []any{
							map[string]any{"type": "text", "text": string(req.Args)},
						},
					}
				}
			},
			onResult: func(id string, q map[string]string) (int, any) {
				return http.StatusOK, resultcache.SliceResult{
					ResultID:   id,
					ToolID:     "srv__overflow",
					TotalBytes: 4096,
					Offset:     100,
					Returned:   50,
					Truncated:  q["select"] == "",
					NextOffset: 150,
					Content:    `{"item":"sliced"}`,
				}
			},
		}
		startToolsStubDaemon(t, runtimeDir, stubs)

		// --args base + repeatable --arg overrides with full JSON coercion & quoted-string escape hatch.
		stdout, stderr, code := invokeRun(context.Background(), []string{
			"call", "srv__echo",
			"--args", `{"base":1,"override":"old"}`,
			"--arg", "override=new",
			"--arg", "override=newest",
			"--arg", "flag=true",
			"--arg", "off=false",
			"--arg", "nothing=null",
			"--arg", "num=42",
			"--arg", "flt=3.5",
			"--arg", `obj={"nested":1}`,
			"--arg", `arr=[1,"two"]`,
			"--arg", `quoted="42"`,
			"--arg", "raw=42abc",
			"--arg", "empty=",
			"--profile", "ops",
			"--max-bytes", "4096",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Equal(t, "ops", stubs.lastCall.Profile)
		assert.Equal(t, 4096, stubs.lastCall.MaxBytes)
		assert.JSONEq(t, `{
			"base": 1,
			"override": "newest",
			"flag": true,
			"off": false,
			"nothing": null,
			"num": 42,
			"flt": 3.5,
			"obj": {"nested": 1},
			"arr": [1, "two"],
			"quoted": "42",
			"raw": "42abc",
			"empty": ""
		}`, stdout)

		// --args-file path + --arg override.
		argsFile := filepath.Join(shortTempDir(t, "mcphub-args-*"), "args.json")
		require.NoError(t, os.WriteFile(argsFile, []byte(`{"from_file":true,"k":"file"}`), 0o600))
		stdout, stderr, code = invokeRun(context.Background(), []string{
			"call", "srv__echo", "--args-file", argsFile, "--arg", "k=cli",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.JSONEq(t, `{"from_file":true,"k":"cli"}`, stdout)

		// --args-file - reads from stdin.
		var outBuf, errBuf bytes.Buffer
		code = run(context.Background(), []string{"call", "srv__echo", "--args-file", "-", "--json"}, appIO{
			stdin:  strings.NewReader(`{"via_stdin":123}`),
			stdout: &outBuf,
			stderr: &errBuf,
		})
		require.Equal(t, exitOK, code, "stderr: %s", errBuf.String())
		assert.Empty(t, errBuf.String())
		var callResp daemon.ToolCallResponse
		require.NoError(t, json.Unmarshal(outBuf.Bytes(), &callResp))
		assert.Equal(t, "srv__echo", callResp.ToolID)

		// Multimodal content rendering.
		stdout, stderr, code = invokeRun(context.Background(), []string{"call", "srv__multimodal"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		assert.Contains(t, stdout, "hello world\n")
		assert.Contains(t, stdout, "[image: image/png, 4 bytes base64]\n")
		assert.Contains(t, stdout, "[audio: audio/wav, 8 bytes base64]\n")
		assert.Contains(t, stdout, "[resource_link: spec (file:///spec.md)]\n")
		assert.Contains(t, stdout, "[resource: file:///a.txt]\ninline-res\n")
		assert.Contains(t, stdout, "[resource: file:///b.bin]\n[blob: 4 bytes base64]\n")
		assert.Contains(t, stdout, `"type": "custom"`)

		// The argument note stays off stdout.
		stdout, stderr, code = invokeRun(context.Background(), []string{"call", "srv__noted"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.JSONEq(t, `{"ok":true}`, stdout)
		assert.Equal(t, "the note\n", stderr)

		// StructuredContent fallback when Content is empty.
		stdout, stderr, code = invokeRun(context.Background(), []string{"call", "srv__structured"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.JSONEq(t, `{"ok":true,"count":3}`, stdout)

		// Overflow hint goes to stderr, anchored to the guard footer (ignoring preview ?offset=0).
		stdout, stderr, code = invokeRun(context.Background(), []string{"call", "srv__overflow"})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Contains(t, stdout, "https://api.example.com/items?offset=0")
		assert.Contains(t, stderr, "[overflow cached as result_id=res_abc123; inspect with: hub call --result-id res_abc123 --select '<jq>' | --offset 16384]")

		// --result-id human slicing with truncation footer on stderr.
		stdout, stderr, code = invokeRun(context.Background(), []string{
			"call", "--result-id", "res_abc123", "--offset", "100", "--max-bytes", "50",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.JSONEq(t, `{"item":"sliced"}`, stdout)
		assert.True(t, strings.HasSuffix(stdout, "\n"))
		assert.Contains(t, stderr, "[truncated: showing 50/4096 bytes from offset 100; next: hub call --result-id res_abc123 --offset 150]")
		assert.Equal(t, "res_abc123", stubs.lastResult)

		// --result-id with --select and --json.
		stdout, stderr, code = invokeRun(context.Background(), []string{
			"call", "--result-id", "res_abc123", "--select", ".item", "--json",
		})
		require.Equal(t, exitOK, code, "stderr: %s", stderr)
		assert.Empty(t, stderr)
		var sliceResp resultcache.SliceResult
		require.NoError(t, json.Unmarshal([]byte(stdout), &sliceResp))
		assert.Equal(t, "res_abc123", sliceResp.ResultID)
		assert.JSONEq(t, `{"item":"sliced"}`, sliceResp.Content)
	})

	t.Run("negative flag validation, mutual exclusions, and args errors", func(t *testing.T) {
		badFile := filepath.Join(shortTempDir(t, "mcphub-badargs-*"), "bad.json")
		require.NoError(t, os.WriteFile(badFile, []byte(`[1,2,3]`), 0o600))

		tests := []struct {
			name          string
			args          []string
			wantCode      int
			wantStderrSub string
		}{
			{
				name:          "missing tool id and result-id",
				args:          []string{"call"},
				wantCode:      exitUsage,
				wantStderrSub: "tool ID (or --result-id) is required",
			},
			{
				name:          "extra positional tool id",
				args:          []string{"call", "a__b", "c__d"},
				wantCode:      exitUsage,
				wantStderrSub: `unexpected argument "c__d"`,
			},
			{
				name:          "blank tool id",
				args:          []string{"call", "  "},
				wantCode:      exitUsage,
				wantStderrSub: "tool ID must not be empty",
			},
			{
				name:          "empty result-id",
				args:          []string{"call", "--result-id", "  "},
				wantCode:      exitUsage,
				wantStderrSub: "--result-id must not be empty",
			},
			{
				name:          "result-id combined with positional tool id",
				args:          []string{"call", "a__b", "--result-id", "res_1"},
				wantCode:      exitUsage,
				wantStderrSub: "--result-id cannot be combined with a tool ID",
			},
			{
				name:          "result-id combined with --args",
				args:          []string{"call", "--result-id", "res_1", "--args", "{}"},
				wantCode:      exitUsage,
				wantStderrSub: "--result-id cannot be combined with --args",
			},
			{
				name:          "result-id combined with --args-file",
				args:          []string{"call", "--result-id", "res_1", "--args-file", badFile},
				wantCode:      exitUsage,
				wantStderrSub: "--result-id cannot be combined with --args",
			},
			{
				name:          "result-id combined with --arg",
				args:          []string{"call", "--result-id", "res_1", "--arg", "k=v"},
				wantCode:      exitUsage,
				wantStderrSub: "--result-id cannot be combined with --args",
			},
			{
				name:          "select without result-id",
				args:          []string{"call", "a__b", "--select", ".items"},
				wantCode:      exitUsage,
				wantStderrSub: "--select and --offset require --result-id",
			},
			{
				name:          "offset without result-id",
				args:          []string{"call", "a__b", "--offset", "10"},
				wantCode:      exitUsage,
				wantStderrSub: "--select and --offset require --result-id",
			},
			{
				name:          "args and args-file mutually exclusive",
				args:          []string{"call", "a__b", "--args", "{}", "--args-file", badFile},
				wantCode:      exitUsage,
				wantStderrSub: "mutually exclusive",
			},
			{
				name:          "empty args-file",
				args:          []string{"call", "a__b", "--args-file", " "},
				wantCode:      exitUsage,
				wantStderrSub: "--args-file must not be empty",
			},
			{
				name:          "negative offset",
				args:          []string{"call", "--result-id", "res_1", "--offset", "-5"},
				wantCode:      exitUsage,
				wantStderrSub: "--offset must be >= 0",
			},
			{
				name:          "negative max-bytes",
				args:          []string{"call", "a__b", "--max-bytes", "-1"},
				wantCode:      exitUsage,
				wantStderrSub: "--max-bytes must be >= 0",
			},
			{
				name:          "unknown flag",
				args:          []string{"call", "a__b", "--unknown"},
				wantCode:      exitUsage,
				wantStderrSub: "flag provided but not defined",
			},
			{
				name:          "invalid JSON in --args",
				args:          []string{"call", "a__b", "--args", "{broken"},
				wantCode:      exitUsage,
				wantStderrSub: "invalid --args",
			},
			{
				name:          "non-object JSON in --args",
				args:          []string{"call", "a__b", "--args", "[1,2]"},
				wantCode:      exitUsage,
				wantStderrSub: "must be a JSON object",
			},
			{
				name:          "trailing tokens in --args",
				args:          []string{"call", "a__b", "--args", "{} {}"},
				wantCode:      exitUsage,
				wantStderrSub: "trailing data",
			},
			{
				name:          "empty --args",
				args:          []string{"call", "a__b", "--args", ""},
				wantCode:      exitUsage,
				wantStderrSub: "expected a JSON object",
			},
			{
				name:          "bad --arg missing equals",
				args:          []string{"call", "a__b", "--arg", "noequals"},
				wantCode:      exitUsage,
				wantStderrSub: "expected key=value",
			},
			{
				name:          "bad --arg empty key",
				args:          []string{"call", "a__b", "--arg", "=value"},
				wantCode:      exitUsage,
				wantStderrSub: "expected key=value",
			},
			{
				name:          "missing --args-file path",
				args:          []string{"call", "a__b", "--args-file", "/nonexistent/path/args.json"},
				wantCode:      exitError,
				wantStderrSub: "open --args-file",
			},
			{
				name:          "non-object JSON in --args-file",
				args:          []string{"call", "a__b", "--args-file", badFile},
				wantCode:      exitError,
				wantStderrSub: "must be a JSON object",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stdout, stderr, code := invokeRun(context.Background(), tc.args)
				assert.Equal(t, tc.wantCode, code)
				assert.Empty(t, stdout)
				assert.Contains(t, stderr, tc.wantStderrSub)
			})
		}

		// Oversized stdin --args-file fails cleanly.
		var outBuf, errBuf bytes.Buffer
		oversized := strings.Repeat("a", maxCallArgsBytes+10)
		code := run(context.Background(), []string{"call", "a__b", "--args-file", "-"}, appIO{
			stdin:  strings.NewReader(oversized),
			stdout: &outBuf,
			stderr: &errBuf,
		})
		assert.Equal(t, exitError, code)
		assert.Empty(t, outBuf.String())
		assert.Contains(t, errBuf.String(), "exceeds")
	})

	t.Run("negative HTTP 401, 403, result 404, and upstream is_error exit 1", func(t *testing.T) {
		runtimeDir, _ := setupIsolatedEnv(t)
		stubs := &stubDaemonHandlers{
			onCall: func(req daemon.ToolCallRequest) (int, any) {
				switch req.ID {
				case "linear__list":
					return http.StatusUnauthorized, daemon.ErrorResponse{Error: "authentication required; run hub login linear"}
				case "k8s__delete":
					return http.StatusForbidden, daemon.ErrorResponse{Error: "policy denied destructive tool k8s__delete"}
				case "srv__tool_err":
					return http.StatusOK, daemon.ToolCallResponse{
						ToolID:  "srv__tool_err",
						Tier:    "read",
						IsError: true,
						Content: []any{map[string]any{"type": "text", "text": "upstream failed cleanly"}},
					}
				default:
					return http.StatusInternalServerError, daemon.ErrorResponse{Error: "boom"}
				}
			},
			onResult: func(_ string, _ map[string]string) (int, any) {
				return http.StatusNotFound, daemon.ErrorResponse{Error: "result_id not found or expired"}
			},
		}
		startToolsStubDaemon(t, runtimeDir, stubs)

		// 401 -> exit 1 with actionable auth message.
		stdout, stderr, code := invokeRun(context.Background(), []string{"call", "linear__list"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "hub login linear")

		// 403 -> exit 1 with policy message.
		stdout, stderr, code = invokeRun(context.Background(), []string{"call", "k8s__delete"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "policy denied")

		// Result slice 404 -> exit 1.
		stdout, stderr, code = invokeRun(context.Background(), []string{"call", "--result-id", "expired"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stdout)
		assert.Contains(t, stderr, "not found or expired")

		// Upstream is_error: true writes payload to stdout AND exits 1 (human AND --json).
		stdout, stderr, code = invokeRun(context.Background(), []string{"call", "srv__tool_err"})
		assert.Equal(t, exitError, code)
		assert.Equal(t, "upstream failed cleanly\n", stdout)
		assert.Empty(t, stderr)

		stdout, stderr, code = invokeRun(context.Background(), []string{"call", "srv__tool_err", "--json"})
		assert.Equal(t, exitError, code)
		assert.Empty(t, stderr)
		var resp daemon.ToolCallResponse
		require.NoError(t, json.Unmarshal([]byte(stdout), &resp))
		assert.True(t, resp.IsError)
	})
}
