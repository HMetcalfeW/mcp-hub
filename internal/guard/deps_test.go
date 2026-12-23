package guard

import (
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/resultcache"
)

// A program that embeds the guard must not have to build a jq engine.
func TestNoJQDependency(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".").Output()
	require.NoError(t, err)
	assert.Contains(t, string(out), "internal/guard")
	assert.NotContains(t, string(out), "gojq")
}

// The two ceilings are declared apart to keep the packages apart.
func TestSliceCeilingMatchesOutputCeiling(t *testing.T) {
	assert.Equal(t, DefaultMaxOutputBytes, resultcache.DefaultMaxOutputBytes)
}
