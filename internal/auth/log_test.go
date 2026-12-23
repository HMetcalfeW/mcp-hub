package auth

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
)

func TestNoLoggerDiscards(t *testing.T) {
	t.Parallel()

	ts, err := NewPersistingTokenSource(nil, TokenRecord{Server: "srv", Token: &oauth2.Token{}}, nil, nil)
	require.NoError(t, err)
	handler := NewDaemonOAuthHandler(DaemonOAuthHandlerOptions{Server: "srv"})
	login, err := resolveLoginOptions(LoginOptions{Server: "srv", Endpoint: "https://example.com/mcp", Store: NewFileStore("t")})
	require.NoError(t, err)

	for name, log := range map[string]*slog.Logger{"token source": ts.logger, "handler": handler.logger, "login": login.logger} {
		assert.False(t, log.Enabled(t.Context(), slog.LevelError), name)
	}
}

func TestCallbackServerLogsToTheLoginLogger(t *testing.T) {
	t.Parallel()

	var got []string
	cb, err := startCallbackServer(t.Context(), hublog.New(func(_ hublog.Level, msg string, _ ...any) {
		got = append(got, msg)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = cb.srv.Close() })

	require.NotNil(t, cb.srv.ErrorLog)
	cb.srv.ErrorLog.Print("accept failed")
	assert.Equal(t, []string{"accept failed"}, got)
}
