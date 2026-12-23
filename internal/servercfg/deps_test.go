package servercfg

import (
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A program that embeds these packages must not have to build a TOML library.
func TestNoTOMLDependency(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".", "../catalog").Output()
	require.NoError(t, err)
	assert.Contains(t, string(out), "internal/catalog")
	assert.NotContains(t, string(out), "toml")
}
