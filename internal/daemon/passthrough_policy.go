package daemon

import (
	"encoding/json"
	"fmt"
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
	view effectiveView,
	srvCfg config.ServerConfig,
	u *pool.Upstream,
	toolName string,
	meta *mrtrCallMeta,
	args json.RawMessage,
	reqState string,
	inResp mcp.InputResponseMap,
) (approved bool, reply *mcp.CallToolResult, protoErr error) {
	policy := view.cfg.Policy
	if !policy.HasToolRulesFor(meta.targetKey, meta.serverName) {
		return false, nil, nil
	}
	rules := view.rules()

	tools := u.Tools()
	i := slices.IndexFunc(tools, func(t *mcp.Tool) bool { return t != nil && t.Name == toolName })
	if i < 0 {
		return false, applyToUnlisted(rec, rules, meta.targetKey, meta.serverName), nil
	}
	class, err := catalog.Classify(tools[i], policy.EffectiveStrictDestructive(meta.serverName), srvCfg.ReadOnlyOverrides)
	if err != nil {
		rec.outcome, rec.reason = outcomeFailed, "the definition could not be read"
		return false, toolErrorResult("failed to classify tool \"" + meta.targetKey + "\": " + err.Error()), nil
	}

	dec := rules.Evaluate(meta.targetKey, meta.serverName, class.Tier, class.Tier)
	if dec.BuiltInDefault {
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
	subject := guard.Subject{Caller: sessionID, Tool: meta.targetKey, Hash: class.Hash, Tier: class.Tier, Args: args, Override: dec.Override}
	return d.confirmCall(rec, req, sessionID, dec, subject, *meta, reqState, inResp)
}

// applyToUnlisted applies the written rules to a tool the server no longer
// lists, whose definition, and so tier, is not known. A nil reply lets the call
// go on.
func applyToUnlisted(rec *callRecord, rules guard.Policy, toolID, serverName string) *mcp.CallToolResult {
	gone := fmt.Sprintf("server %q no longer lists it", serverName)
	if rules.Tools[toolID] != "" {
		dec := rules.Evaluate(toolID, serverName, "", "")
		rec.decided("", dec)
		switch dec.Action {
		case guard.ActionAllow:
			return nil
		case guard.ActionAsk:
			rec.refuse(refusalReasons[engine.NotFound])
			return toolErrorResult(fmt.Sprintf("tool %q is refused: %s, so the hub cannot ask about it as %s requires; %s",
				toolID, gone, dec.Setting, dec.Override))
		}
		rec.refuse(refusalReasons[engine.Denied])
		return toolErrorResult(dec.Reason)
	}

	var (
		needed   []string
		override string
	)
	for _, tier := range []guard.Tier{guard.TierWrite, guard.TierDestructive} {
		if dec := rules.Evaluate(toolID, serverName, tier, tier); !dec.BuiltInDefault && dec.Action != guard.ActionAllow {
			needed, override = append(needed, dec.Setting), dec.Override
		}
	}
	if len(needed) == 0 {
		return nil
	}
	rec.refuse(refusalReasons[engine.NotFound])
	return toolErrorResult(fmt.Sprintf("tool %q is refused: %s, so its tier is unknown and %s cannot be applied; %s",
		toolID, gone, strings.Join(needed, " and "), override))
}
