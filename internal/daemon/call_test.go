package daemon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
)

func TestRecheckFollowsRepoTrust(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfgPath := writeTestConfig(t, dir, config.Default())
	repo := createTestGitRepo(t, "recheck")
	server := mockUpstreamConfig(config.ScopeShared, "rich", "--tag", "v1")
	repoCfg := writeRepoConfig(t, repo, map[string]config.ServerConfig{"repo_srv": server})
	trustRepoConfig(t, config.TrustedPath(filepath.Dir(cfgPath)), repoCfg)
	d := newTestDaemonDirect(t, Options{
		RuntimeDir: dir, ConfigPath: cfgPath, Version: "1.0.0",
		TrustPath: config.TrustedPath(filepath.Dir(cfgPath)),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	host, target, callErr := d.callTarget(d.resolveEffectiveView(repo), "sess", "", repo, "repo_srv__valid_tool")
	require.Nil(t, callErr)
	u, err := host.Connect(ctx, target)
	require.NoError(t, err)
	require.NoError(t, host.Recheck(target, u))

	server.Args = append(server.Args, "--changed")
	writeRepoConfig(t, repo, map[string]config.ServerConfig{"repo_srv": server})
	require.ErrorContains(t, host.Recheck(target, u), "repo_srv")
}

func TestStaleOverrideIsLogged(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	srv := mockUpstreamConfig(config.ScopeShared, "meta")
	srv.ReadOnlyOverrides = []config.ReadOnlyOverride{{Tool: "unannotated_get", DefinitionHash: strings.Repeat("0", 64)}}
	cfg.Servers["srv"] = srv
	d := newTestDaemonDirect(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0"})
	var logged bytes.Buffer
	d.logger = slog.New(slog.NewTextHandler(&logged, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	res, err := d.execMetaToolCall(ctx, nil, "sess", passthroughParams{}, guard.TierWrite,
		metaCallInput{ID: "srv__unannotated_get"})
	require.NoError(t, err)
	assert.False(t, res.IsError)
	assert.Contains(t, logged.String(), "read_only_override hash mismatch")
}

// A continuation whose call is refused before anything is sent is dropped, so
// the suspended call behind it does not linger.
func TestRefusedContinuationIsAborted(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultDestructive = config.PolicyDeny
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta")
	d := newTestDaemonDirect(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0"})
	b := d.bridges.ensure("sess")
	t.Cleanup(func() { d.releaseSessionUpstreams("sess") })
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	meta := mrtrCallMeta{method: mcpMethodCallTool, serverName: "srv", targetKey: "srv__delete_record"}
	state, err := b.mrtr.storeNativeEntry(meta, false, nativePhaseForwardUpstream, "up", nil, nil, nil)
	require.NoError(t, err)

	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{RequestState: state}}
	res, err := d.execMetaToolCall(ctx, req, "sess", passthroughParams{}, guard.TierDestructive,
		metaCallInput{ID: "srv__delete_record"})
	require.NoError(t, err)
	assert.True(t, res.IsError)

	_, err = b.mrtr.verifyTokenForConfirmBypass(state, meta)
	require.ErrorContains(t, err, "not found")
}

func TestListFailedRecordsThatSignInIsNeeded(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta")
	d := newTestDaemonDirect(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0"})
	host, target, callErr := d.callTarget(d.resolveEffectiveView(""), "sess", "", "", "srv__any")
	require.Nil(t, callErr)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	refused := fmt.Errorf("tools/list: %w", auth.ErrAuthRequired)
	require.Error(t, host.ListFailed(cancelled, target, refused))
	assert.False(t, d.catalogSnapshot().Servers["srv"].AuthRequired, "a cancelled call records nothing")

	require.ErrorIs(t, host.ListFailed(context.Background(), target, refused), auth.ErrAuthRequired)
	assert.True(t, d.catalogSnapshot().Servers["srv"].AuthRequired)
}

// The words each way in puts before the error of a failed request, and that a
// caller who gave up is told none.
func TestWhatAFailedRequestSays(t *testing.T) {
	t.Parallel()
	broke := errors.New("it broke")
	host := &daemonHost{d: &Daemon{logger: slog.New(slog.DiscardHandler)}}
	target := core.Target{Server: "srv", ID: "srv__read"}
	for stage, want := range map[core.Stage]string{
		core.StageList: `failed to refresh tools for server "srv": it broke`,
		core.StageCall: `upstream tool call "srv__read" failed: it broke`,
	} {
		failed, err := host.callFailure(t.Context(), target, &core.Failure{Stage: stage, Err: broke})
		require.NoError(t, err)
		assert.Equal(t, want, failed.msg)
	}

	gone, cancel := context.WithCancel(t.Context())
	cancel()
	failed, err := host.callFailure(gone, target, &core.Failure{Stage: core.StageCall, Err: broke})
	assert.Nil(t, failed)
	require.ErrorIs(t, err, context.Canceled)

	handle := &passthroughServerHandle{serverName: "srv"}
	refused := fmt.Errorf("%w: it broke", auth.ErrForbidden)
	res, err := (&Daemon{}).handlePassthroughToolError(effectiveView{}, config.ServerConfig{}, handle, nil, true, refused)
	require.NoError(t, err)
	assert.Equal(t, `server "srv" refused the call: `+refused.Error(), extractResultText(t, res))
}
