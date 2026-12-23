package testutil

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// RunWithThrowawayHome is what every package's TestMain runs its tests through.
// It points every folder the hub defaults to at a temporary home, and fails the
// run if a test left anything in one: a test names its own folders, so that no
// test reaches a person's files and none sees what another wrote.
func RunWithThrowawayHome(run func() int) int {
	home, err := os.MkdirTemp("", "hh")
	if err != nil {
		fmt.Fprintln(os.Stderr, "throwaway home:", err)
		return 1
	}
	defer func() { _ = os.RemoveAll(home) }()

	if err := useHome(home); err != nil {
		fmt.Fprintln(os.Stderr, "throwaway home:", err)
		return 1
	}
	code := run()

	var used []string
	_ = filepath.WalkDir(home, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.Contains(path, string(filepath.Separator)+"mcp-hub") {
			used = append(used, strings.TrimPrefix(path, home))
		}
		return nil
	})
	if len(used) > 0 {
		fmt.Fprintf(os.Stderr, "tests used the default folders; give each test its own: %s\n", strings.Join(used, ", "))
		return 1
	}
	return code
}

func useHome(home string) error {
	// The go command finds its caches and settings under the home folder, and
	// some tests run it.
	out, err := exec.CommandContext(context.Background(), "go", "env", "GOENV", "GOCACHE", "GOPATH", "GOMODCACHE").Output()
	if err != nil {
		return fmt.Errorf("go env: %w", err)
	}
	for i, value := range strings.Split(strings.TrimRight(string(out), "\r\n"), "\n") {
		key := []string{"GOENV", "GOCACHE", "GOPATH", "GOMODCACHE"}[i]
		if err := os.Setenv(key, strings.TrimSpace(value)); err != nil {
			return err
		}
	}
	for _, key := range []string{"MCP_HUB_CONFIG", "MCP_HUB_RUNTIME_DIR", "MCP_HUB_CACHE_DIR", "MCP_HUB_AUTH_DIR"} {
		if err := os.Unsetenv(key); err != nil {
			return err
		}
	}
	for key, dir := range map[string]string{
		"HOME": "", "USERPROFILE": "",
		"XDG_CONFIG_HOME": "c", "XDG_CACHE_HOME": "k", "XDG_DATA_HOME": "d", "XDG_RUNTIME_DIR": "r",
		"APPDATA": "a", "LOCALAPPDATA": "l",
	} {
		if err := os.Setenv(key, filepath.Join(home, dir)); err != nil {
			return err
		}
	}
	return nil
}
