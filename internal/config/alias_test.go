package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

func TestAliasedRules(t *testing.T) {
	require.ErrorIs(t, ValidateServerName(""), ErrInvalidServer)
	assert.Equal(t, "https://example.com/mcp", RedactURL("https://u:p@example.com/mcp?k=v"))
}

// errors.Is in a caller must keep matching errors that servercfg returns.
func TestAliasedErrorsAreTheSameValues(t *testing.T) {
	assert.Same(t, servercfg.ErrInvalidConfig, ErrInvalidConfig)
	assert.Same(t, servercfg.ErrInvalidServer, ErrInvalidServer)
	assert.Same(t, servercfg.ErrInvalidPolicy, ErrInvalidPolicy)

	cfg := Default()
	require.NoError(t, cfg.AddServer("a", ServerConfig{Command: "bin"}))
	require.ErrorIs(t, cfg.AddServer("a", ServerConfig{Command: "bin"}), servercfg.ErrAlreadyExists)
	require.ErrorIs(t, cfg.RemoveServer("b"), servercfg.ErrNotFound)
}
