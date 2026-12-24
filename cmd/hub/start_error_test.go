package main

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// With a config the daemon cannot read, the command that starts it names the line that is wrong.
func TestAWrongConfigIsNamedByTheCommandThatStartsTheDaemon(t *testing.T) {
	t.Parallel()

	h := newE2EHarness(t, buildHubBinary(t, e2eVersion))
	require.NoError(t, os.WriteFile(h.cfgPath, []byte("[servers.a]\ncommand = [\"x\"]\n"), 0o600))

	for _, args := range [][]string{{"tools", "list"}, {"stdio"}} {
		_, stderr, code := h.runHub(t, args...)
		assert.Equal(t, 1, code, args)
		assert.Contains(t, stderr, "the daemon did not start: load initial config: invalid config", args)
		assert.Contains(t, stderr, "line 2 (last key", args)
		assert.Contains(t, stderr, "hubd.log", args)
		assert.NoFileExists(t, config.SocketPath(h.runtimeDir), args)
	}
}
