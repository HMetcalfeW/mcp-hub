package catalog

import (
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A program that embeds the catalog must not have to build a jq engine.
func TestNoJQDependency(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".").Output()
	require.NoError(t, err)
	assert.Contains(t, string(out), "internal/guard")
	assert.NotContains(t, string(out), "gojq")
}
