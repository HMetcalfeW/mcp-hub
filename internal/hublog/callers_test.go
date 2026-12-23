package hublog_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These take a logger last and discard without one, so a caller that leaves it
// out loses a line without any other sign. The number is the argument count.
var takesLogger = map[string]int{
	"RewriteContentResourceURIs":       3,
	"RewritePromptMessageResourceURIs": 3,
	"RewriteReadResourceResultURIs":    4,
	"BuildServerEntry":                 5,
	"BuildServerEntryFromSnapshot":     5,
	"atomicfile.Lock":                  2,
	"atomicfile.WriteFile":             3,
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
	"log.Print", "log.Printf", "log.Println", "log.Fatal", "log.Fatalf", "log.Panic", "log.Panicf",
}

func TestCallersChooseTheLogger(t *testing.T) {
	t.Parallel()

	files := token.NewFileSet()
	err := filepath.WalkDir("..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		file, err := parser.ParseFile(files, path, nil, 0)
		if err != nil {
			return err
		}
		rel := strings.TrimPrefix(filepath.ToSlash(path), "../")
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			var name, qualified string
			switch fn := call.Fun.(type) {
			case *ast.Ident:
				name = fn.Name
			case *ast.SelectorExpr:
				name = fn.Sel.Name
				if x, ok := fn.X.(*ast.Ident); ok {
					qualified = x.Name + "." + name
				}
			}
			want, ok := takesLogger[qualified]
			if !ok {
				want, ok = takesLogger[name]
			}
			if ok {
				assert.Len(t, call.Args, want, "%s: pass a logger", files.Position(call.Pos()))
			}
			if slices.Contains(globalLogFuncs, qualified) {
				assert.Contains(t, mayChooseGlobal, rel, "%s uses the global logger", files.Position(call.Pos()))
			}
			return true
		})
		return nil
	})
	require.NoError(t, err)
}
