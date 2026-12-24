package daemon

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/engine"
	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// applyWrittenPolicy holds a passthrough call to the rules written in the
// policy. The built-in defaults are left to the agent, which asks its own user.
// A reply or an error answers the call and nothing is sent.
func (d *Daemon) applyWrittenPolicy(
	rec *callRecord,
	req *mcp.CallToolRequest,
	sessionID string,
	policy config.PolicyConfig,
	srvCfg config.ServerConfig,
	u *pool.Upstream,
	toolName string,
	meta *mrtrCallMeta,
	args json.RawMessage,
	reqState string,
	inResp mcp.InputResponseMap,
) (approved bool, reply *mcp.CallToolResult, protoErr error) {
	if !policy.HasToolRules() {
		return false, nil, nil
	}

	var def *mcp.Tool
	tools := u.Tools()
	if i := slices.IndexFunc(tools, func(t *mcp.Tool) bool { return t != nil && t.Name == toolName }); i >= 0 {
		def = tools[i]
	}
	// A tool the server no longer lists cannot be classified, and is refused.
	class, err := catalog.Classify(def, policy.EffectiveStrictDestructive(meta.serverName), srvCfg.ReadOnlyOverrides)
	if err != nil {
		rec.outcome, rec.reason = outcomeFailed, "the definition could not be read"
		return false, toolErrorResult("failed to classify tool \"" + meta.targetKey + "\": " + err.Error()), nil
	}

	dec := configPolicyToGuard(policy).Evaluate(meta.targetKey, meta.serverName, class.Tier, class.Tier)
	if strings.HasPrefix(dec.Rule, "built_in.") {
		dec = guard.Decision{Allowed: true, Action: guard.ActionAllow, Rule: "passthrough"}
	}
	rec.decided(class.Tier, dec)
	if dec.Action == guard.ActionDeny {
		rec.refuse(refusalReasons[engine.Denied])
		return false, toolErrorResult(dec.Reason), nil
	}
	if dec.Action == guard.ActionAsk {
		if err := engine.Approvable(meta.targetKey, args); err != nil {
			rec.refuse(refusalReasons[engine.BadArgs])
			return false, toolErrorResult(err.Error()), nil
		}
	}

	meta.defHash = class.Hash
	subject := guard.Subject{Caller: sessionID, Tool: meta.targetKey, Hash: class.Hash, Tier: class.Tier, Args: args}
	return d.confirmCall(rec, req, sessionID, dec, subject, *meta, reqState, inResp)
}
