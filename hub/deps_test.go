package hub_test

import (
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A program that embeds the hub must not have to build what only the daemon's
// config file and result paging need.
func TestPublicPackagesBuildNoTOMLOrJQ(t *testing.T) {
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".", "../hubtest").Output()
	require.NoError(t, err)
	assert.Contains(t, string(out), "internal/engine")
	assert.NotContains(t, string(out), "toml")
	assert.NotContains(t, string(out), "gojq")
}
