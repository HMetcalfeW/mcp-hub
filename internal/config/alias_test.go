package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAliasedRules(t *testing.T) {
	assert.NoError(t, ValidateDaemon(DaemonConfig{}))
	assert.NoError(t, ValidatePolicy(DefaultPolicy()))
	require.ErrorIs(t, ValidateServerName(""), ErrInvalidServer)
	assert.Equal(t, "https://example.com/mcp", RedactURL("https://u:p@example.com/mcp?k=v"))
}
