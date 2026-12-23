package hublog_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These take a logger last. Every caller there is today belongs to the daemon
// or a command, whose lines have always gone to the global logger. A library
// caller with a logger of its own needs an exception here.
var takeLogger = []string{
	"RewriteContentResourceURIs", "RewritePromptMessageResourceURIs",
	"RewriteReadResourceResultURIs", "BuildServerEntry",
	"BuildServerEntryFromSnapshot", "atomicfile.Lock", "atomicfile.WriteFile",
}

// The daemon's and the commands' own files, which choose the global logger.
var mayChooseGlobal = []string{
	"catalog/store.go", "catalog/sync.go", "auth/store.go",
	"config/store.go", "config/trust.go", "daemon/http_mcp.go",
	"daemon/mcp_bridge.go", "daemon/sync.go",
}

var globalLogFuncs = []string{
	"slog.Default", "slog.Debug", "slog.DebugContext", "slog.Info", "slog.InfoContext",
	"slog.Warn", "slog.WarnContext", "slog.Error", "slog.ErrorContext", "slog.Log", "slog.LogAttrs",
	"log.Default", "log.Print", "log.Printf", "log.Println", "log.Fatal", "log.Fatalf", "log.Panic", "log.Panicf",
}

func TestCallersChooseTheLogger(t *testing.T) {
	t.Parallel()

	seen := map[string]bool{}
	files := token.NewFileSet()
	check := func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		file, err := parser.ParseFile(files, path, nil, 0)
		if err != nil {
			return err
		}
		rel, library := strings.CutPrefix(filepath.ToSlash(path), "../")
		library = library && !strings.HasPrefix(rel, "../")
		// The engine logs only through what its caller gives it: it has no
		// global logger to choose, and no exception in the list above.
		engine := library && strings.HasPrefix(rel, "engine/")
		seen["engine"] = seen["engine"] || engine
		ast.Inspect(file, func(n ast.Node) bool {
			at := func() token.Position { return files.Position(n.Pos()) }
			switch n := n.(type) {
			case *ast.SelectorExpr:
				if engine {
					assert.NotContains(t, globalLogFuncs, types.ExprString(n), "%s: the engine uses the global logger", at())
				}
			case *ast.CompositeLit:
				if n.Type != nil && types.ExprString(n.Type) == "auth.LoginOptions" {
					assert.Equal(t, "log.Default()", field(n, "ErrorLog"), "%s: the command shows the server's errors", at())
					seen["auth.LoginOptions"] = true
				}
			case *ast.CallExpr:
				name := types.ExprString(n.Fun)
				short := name[strings.LastIndex(name, ".")+1:]
				for _, want := range takeLogger {
					if !engine && (want == name || want == short) {
						assert.Equal(t, "slog.Default()", lastArg(n), "%s: wrong logger", at())
						seen[want] = true
					}
				}
				if name == "startCallbackServer" {
					assert.Equal(t, "resolved.errorLog", lastArg(n), "%s", at())
					seen[name] = true
				}
				if library && slices.Contains(globalLogFuncs, name) {
					assert.Contains(t, mayChooseGlobal, rel, "%s uses the global logger", at())
				}
			}
			return true
		})
		return nil
	}
	require.NoError(t, filepath.WalkDir("..", check))
	require.NoError(t, filepath.WalkDir("../../cmd", check))

	// A renamed function would otherwise leave its check matching nothing.
	for _, name := range append([]string{"auth.LoginOptions", "startCallbackServer", "engine"}, takeLogger...) {
		assert.True(t, seen[name], "no call of %s found", name)
	}
}

func lastArg(call *ast.CallExpr) string {
	if len(call.Args) == 0 {
		return ""
	}
	return types.ExprString(call.Args[len(call.Args)-1])
}

func field(lit *ast.CompositeLit, name string) string {
	for _, elt := range lit.Elts {
		if kv, ok := elt.(*ast.KeyValueExpr); ok && types.ExprString(kv.Key) == name {
			return types.ExprString(kv.Value)
		}
	}
	return ""
}
