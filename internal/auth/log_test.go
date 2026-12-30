package auth

import (
	"io"
	"log"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNoLoggerDiscards(t *testing.T) {
	t.Parallel()

	tokens := NewStoredTokens(StoredTokensOptions{Server: "srv"})
	login, err := resolveLoginOptions(LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp", Store: NewFileStore("t")})
	require.NoError(t, err)

	for name, log := range map[string]*slog.Logger{"stored tokens": tokens.refresher.logger, "login": login.logger} {
		assert.False(t, log.Enabled(t.Context(), slog.LevelError), name)
	}
}

func TestCallbackServerErrorsGoWhereTheCallerSays(t *testing.T) {
	t.Parallel()

	opts := LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp", Store: NewFileStore("t")}
	unset, err := resolveLoginOptions(opts)
	require.NoError(t, err)
	assert.Equal(t, io.Discard, unset.errorLog.Writer())

	opts.ErrorLog = log.New(io.Discard, "", 0)
	set, err := resolveLoginOptions(opts)
	require.NoError(t, err)
	assert.Same(t, opts.ErrorLog, set.errorLog)

	cb, err := startCallbackServer(t.Context(), set.errorLog)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cb.srv.Close() })
	assert.Same(t, opts.ErrorLog, cb.srv.ErrorLog)
}
