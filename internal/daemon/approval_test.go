package daemon

import (
	"context"
	"encoding/json"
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
	d, call := interruptible(t, config.PolicyAsk)
	asked, err := call("", "")
	require.NoError(t, err)
	interrupted, err := call(asked.RequestState, "confirm")
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(interrupted.RequestState, mrtrTokenPrefix), interrupted.RequestState)

	redescribe(d)
	_, err = call(interrupted.RequestState, "elicit")
	require.ErrorContains(t, err, "definition changed since it was confirmed")
	_, err = call(interrupted.RequestState, "elicit")
	require.ErrorContains(t, err, "not found", "the refused continuation is dropped, not left pending")
}

// The person approves one value; a repeated key sends the server another first.
func TestApprovalRefusesRepeatedKeys(t *testing.T) {
	t.Parallel()
	f := newApprovalFixture(t)
	sess := f.session(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	call := func(args, approval string) *mcp.CallToolResult {
		params := &mcp.CallToolParams{
			Name:      metaToolCallWrite,
			Arguments: json.RawMessage(`{"id":"srv__unannotated_get","args":` + args + `}`),
		}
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

	approval := call(`{"id":"2"}`, "").RequestState
	require.NotEmpty(t, approval)
	refused := call(`{"id":"1","id":"2"}`, approval)
	assert.True(t, refused.IsError)
	assert.Contains(t, extractResultText(t, refused), "repeated")
	assert.True(t, call(`{"id":"1","id":"2"}`, "").IsError, "and nobody is asked about it")
	assert.Zero(t, countLines(t, f.counter))
}

// interruptible is a destructive tool whose server asks a question mid-call.
func interruptible(t *testing.T, action string) (*Daemon, func(state, key string) (*mcp.CallToolResult, error)) {
	t.Helper()
	dir := shortTempDir(t)
	cfg := config.Default()
	cfg.Policy.DefaultDestructive = action
	cfg.Servers["srv"] = sbMockServerConfig(config.ScopeSession)
	sock, d := startSBTestDaemon(t, Options{RuntimeDir: dir, ConfigPath: writeTestConfig(t, dir, cfg), Version: "1.0.0"})
	sess := approvalFixture{sock: sock}.session(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return d, func(state, key string) (*mcp.CallToolResult, error) {
		params := &mcp.CallToolParams{Name: metaToolCallDestructive, Arguments: map[string]any{
			"id": "srv__danger_elicit", "args": map[string]any{"mode": "form", "message": "Confirm upstream"},
		}}
		if state != "" {
			params.RequestState = state
			content := map[string]any{"confirm": true, "approved": true}
			params.InputResponses = mcp.InputResponseMap{key: &mcp.ElicitResult{Action: elicitActionAccept, Content: content}}
		}
		return sess.CallTool(ctx, params)
	}
}

// redescribe records a new definition, as another call reading the list would.
func redescribe(d *Daemon) {
	d.catMu.Lock()
	defer d.catMu.Unlock()
	for i, te := range d.cat.Servers["srv"].Tools {
		if te.Name == "danger_elicit" {
			changed := *te.Tool
			changed.Description = "something else now"
			d.cat.Servers["srv"].Tools[i].Tool = &changed
		}
	}
}

// Nobody confirmed an allowed call, so nothing ties its continuation to the
// definition it started under.
func TestAllowedContinuationSurvivesANewDescription(t *testing.T) {
	t.Parallel()
	d, call := interruptible(t, config.PolicyAllow)
	interrupted, err := call("", "")
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(interrupted.RequestState, mrtrTokenPrefix), interrupted.RequestState)

	redescribe(d)
	done, err := call(interrupted.RequestState, "elicit")
	require.NoError(t, err)
	assert.False(t, done.IsError)
	assert.False(t, done.NeedsInput())
}
