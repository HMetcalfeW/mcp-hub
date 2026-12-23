package daemon

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

type approvalFixture struct {
	sock, state, counter string
}

func newApprovalFixture(t *testing.T) approvalFixture {
	t.Helper()
	dir := shortTempDir(t)
	f := approvalFixture{state: filepath.Join(dir, "state.txt"), counter: filepath.Join(dir, "calls.log")}
	cfg := config.Default()
	cfg.Policy.DefaultWrite = config.PolicyAsk
	cfg.Servers["srv"] = mockUpstreamConfig(config.ScopeShared, "meta",
		"--state-file", f.state, "--call-counter", f.counter)
	f.sock, _, _ = startTestDaemon(t, Options{
		RuntimeDir: dir,
		ConfigPath: writeTestConfig(t, dir, cfg),
		CacheDir:   filepath.Join(dir, "cache"),
		Version:    "1.0.0",
	})
	return f
}

// session is a client that answers the hub's questions by hand.
func (f approvalFixture) session(t *testing.T) *mcp.ClientSession {
	t.Helper()
	_, sess := connectUDSMCPClient(t, f.sock, ModeMeta, modernProtocolVersion, &mcp.ClientOptions{
		MultiRoundTrip: &mcp.MultiRoundTripOptions{Disabled: true},
		Capabilities: &mcp.ClientCapabilities{
			Elicitation: &mcp.ElicitationCapabilities{Form: &mcp.FormElicitationCapabilities{}},
		},
	})
	return sess
}

func callWrite(t *testing.T, sess *mcp.ClientSession, approval string) *mcp.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	params := &mcp.CallToolParams{Name: metaToolCallWrite, Arguments: map[string]any{"id": "srv__unannotated_get"}}
	if approval != "" {
		params.RequestState = approval
		params.InputResponses = mcp.InputResponseMap{
			"confirm": &mcp.ElicitResult{Action: elicitActionAccept, Content: map[string]any{"confirm": true}},
		}
	}
	res, err := sess.CallTool(ctx, params)
	require.NoError(t, err)
	return res
}

func TestApprovalFitsOnlyTheSessionAsked(t *testing.T) {
	t.Parallel()
	f := newApprovalFixture(t)
	asked, other := f.session(t), f.session(t)

	approval := callWrite(t, asked, "").RequestState
	require.NotEmpty(t, approval)

	refused := callWrite(t, other, approval)
	assert.True(t, refused.IsError)
	assert.Contains(t, extractResultText(t, refused), "does not fit this call")
	assert.Zero(t, countLines(t, f.counter))

	assert.False(t, callWrite(t, asked, approval).IsError, "the refusal did not spend it")
	assert.Equal(t, 1, countLines(t, f.counter))
}

func TestApprovalEndsWhenTheDefinitionChanges(t *testing.T) {
	t.Parallel()
	f := newApprovalFixture(t)
	sess := f.session(t)

	approval := callWrite(t, sess, "").RequestState
	require.NotEmpty(t, approval)

	// The tool changes, and another call reads the new list first.
	require.NoError(t, os.WriteFile(f.state, []byte("v2"), 0o600))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: metaToolCallRead, Arguments: map[string]any{"id": "srv__nope"}})
	require.NoError(t, err)

	refused := callWrite(t, sess, approval)
	assert.True(t, refused.IsError)
	assert.Contains(t, extractResultText(t, refused), "does not fit this call")
	assert.Zero(t, countLines(t, f.counter))

	// Asking again shows the person the call as it is now.
	again := callWrite(t, sess, "").RequestState
	require.NotEmpty(t, again)
	assert.False(t, callWrite(t, sess, again).IsError)
	assert.Equal(t, 1, countLines(t, f.counter))
}

// A confirmed call that the server interrupts to ask something carries the
// approval in its continuation, which must end with the definition too.
func TestCarriedApprovalEndsWhenTheDefinitionChanges(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultDestructive = config.PolicyAsk
	cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
	sock, d := startSBTestDaemon(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0"})
	f := approvalFixture{sock: sock}
	sess := f.session(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	call := func(state, key string, content map[string]any) (*mcp.CallToolResult, error) {
		params := &mcp.CallToolParams{Name: metaToolCallDestructive, Arguments: map[string]any{
			"id": "srv__danger_elicit", "args": map[string]any{"mode": "form", "message": "Confirm upstream"},
		}}
		if state != "" {
			params.RequestState = state
			params.InputResponses = mcp.InputResponseMap{key: &mcp.ElicitResult{Action: elicitActionAccept, Content: content}}
		}
		return sess.CallTool(ctx, params)
	}
	asked, err := call("", "", nil)
	require.NoError(t, err)
	interrupted, err := call(asked.RequestState, "confirm", map[string]any{"confirm": true})
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(interrupted.RequestState, mrtrTokenPrefix), interrupted.RequestState)

	// Another call records a new definition.
	d.catMu.Lock()
	for i, te := range d.cat.Servers["srv"].Tools {
		if te.Name == "danger_elicit" {
			changed := *te.Tool
			changed.Description = "something else now"
			d.cat.Servers["srv"].Tools[i].Tool = &changed
		}
	}
	d.catMu.Unlock()

	_, err = call(interrupted.RequestState, "elicit", map[string]any{"approved": true})
	require.ErrorContains(t, err, "MRTR state signature mismatch")
}
