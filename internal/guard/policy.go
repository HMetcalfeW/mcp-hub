// Package guard provides self-contained tool policy evaluation, unified MCP
// elicitation confirmation, selective top-level JSON argument coercion,
// and multimodal-preserving output guardrails.
package guard

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Tier identifies the safety classification of an upstream tool.
type Tier string

const (
	// TierRead denotes read-only tools invoked through call_read.
	TierRead Tier = "read"
	// TierWrite denotes state-mutating non-destructive tools invoked through call_write.
	TierWrite Tier = "write"
	// TierDestructive denotes destructive tools invoked through call_destructive.
	TierDestructive Tier = "destructive"
)

// Action identifies the policy enforcement outcome for a tool invocation.
type Action string

const (
	// ActionAllow permits execution without user confirmation.
	ActionAllow Action = "allow"
	// ActionAsk requires explicit user confirmation via MCP elicitation.
	ActionAsk Action = "ask"
	// ActionDeny blocks execution unconditionally.
	ActionDeny Action = "deny"
)

const (
	defaultConfirmTTL     = 5 * time.Minute
	defaultMaxNonces      = 4096
	confirmTokenVersion   = "v1"
	confirmRequestKey     = "confirm"
	confirmKeyBytes       = 32
	confirmNonceBytes     = 16
	confirmMsgArgsPreview = 512
)

// ServerRule overrides default write and destructive policy actions for a server.
type ServerRule struct {
	DefaultWrite       Action
	DefaultDestructive Action
}

// Policy holds self-contained execution policy rules evaluated by the guard layer.
type Policy struct {
	DefaultWrite       Action
	DefaultDestructive Action
	StrictDestructive  bool
	Servers            map[string]ServerRule
	Tools              map[string]Action // canonical "<server>__<tool>"
	// RepoServers come from a repository's own file, and a rule in config.toml
	// that names one hides it.
	RepoServers map[string]struct{}
}

// Decision captures the result of evaluating a tool call against Policy.
type Decision struct {
	Allowed        bool
	Action         Action
	TierMismatch   bool
	RequiredCaller string
	Reason         string
	Rule           string // the setting that gave Action, as it is logged
	Setting        string // the same, in the words of config.toml
	Override       string // how to allow the tool alone, unless it is allowed
	// BuiltInDefault says that no default_write or default_destructive is
	// written for the call, and the built-in one gave Action.
	BuiltInDefault bool
}

// override says how to allow toolID alone, whatever else is set. The daemon
// does not watch config.toml, so it names the command that has it read again.
func (p Policy) override(toolID, serverName string) string {
	if _, ok := p.RepoServers[serverName]; ok {
		// A server of config.toml starts in whatever folder a client is in, also
		// one that was never trusted.
		return fmt.Sprintf("to override, also declare server %q in config.toml, set %q = \"allow\" under [policy.tools] there, run hub sync and connect again; "+
			"it then runs in every folder, so its command must take nothing from the current one (absolute paths, no npx or python -m)", serverName, toolID)
	}
	return fmt.Sprintf("to override, set %q = \"allow\" under [policy.tools] in config.toml, then run hub sync", toolID)
}

// CallerForTier returns the meta-mode caller tool name for the given Tier.
func CallerForTier(t Tier) string {
	switch t {
	case TierRead:
		return "call_read"
	case TierWrite:
		return "call_write"
	case TierDestructive:
		return "call_destructive"
	default:
		return ""
	}
}

// Evaluate checks strict tier alignment and resolves policy precedence for a tool
// call. Empty tiers are those of a tool whose definition is not known: only its
// entry in Tools decides it.
func (p Policy) Evaluate(toolID, serverName string, actualTier, calledTier Tier) Decision {
	if actualTier != calledTier {
		reqCaller := CallerForTier(actualTier)
		calledCaller := CallerForTier(calledTier)
		if calledCaller == "" {
			calledCaller = string(calledTier)
		}
		return Decision{
			Allowed:        false,
			Action:         ActionDeny,
			TierMismatch:   true,
			Rule:           "tier",
			RequiredCaller: reqCaller,
			Reason:         fmt.Sprintf("tool %q is classified as %q; use %s instead of %s", toolID, actualTier, reqCaller, calledCaller),
		}
	}

	action, from := p.resolveAction(toolID, serverName, actualTier)
	dec := decide(toolID, actualTier, action)
	dec.Rule, dec.Setting, dec.BuiltInDefault = from.rule, from.setting, from.builtInDefault
	if !dec.Allowed {
		dec.Override = p.override(toolID, serverName)
	}
	if action == ActionDeny {
		dec.Reason += ": " + dec.Setting + "; " + dec.Override
	}
	return dec
}

// toolName is how a refusal names a tool, with its tier when that is known.
func toolName(toolID string, tier Tier) string {
	if tier == "" {
		return fmt.Sprintf("tool %q", toolID)
	}
	return fmt.Sprintf("tool %q (%s)", toolID, tier)
}

func decide(toolID string, actualTier Tier, action Action) Decision {
	switch action {
	case ActionAllow:
		return Decision{Allowed: true, Action: ActionAllow}
	case ActionAsk:
		return Decision{
			Allowed: false,
			Action:  ActionAsk,
			Reason:  toolName(toolID, actualTier) + " requires user confirmation",
		}
	case ActionDeny:
		return Decision{
			Allowed: false,
			Action:  ActionDeny,
			Reason:  toolName(toolID, actualTier) + " is denied by policy",
		}
	default:
		return Decision{
			Allowed: false,
			Action:  ActionDeny,
			Reason:  fmt.Sprintf("tool %q denied due to unrecognized policy action %q", toolID, action),
		}
	}
}

// source is the setting an action comes from.
type source struct {
	rule, setting  string
	builtInDefault bool
}

func written(rule, key, table string) source {
	return source{rule: rule, setting: key + " under " + table + " in config.toml"}
}

// serverTable is the header of a server's policy. A name with a dot is quoted,
// or TOML reads it as two tables.
func serverTable(name string) string {
	if strings.Contains(name, ".") {
		name = strconv.Quote(name)
	}
	return "[policy.servers." + name + "]"
}

func (p Policy) resolveAction(toolID, serverName string, tier Tier) (Action, source) {
	if act, ok := p.Tools[toolID]; ok && act != "" {
		return act, written("policy.tools", fmt.Sprintf("the %q entry", toolID), "[policy.tools]")
	}
	var server, all, fallback Action
	var key string
	switch tier {
	case TierRead:
		return ActionAllow, source{rule: "read"}
	case TierWrite:
		server, all, fallback, key = p.Servers[serverName].DefaultWrite, p.DefaultWrite, ActionAllow, "default_write"
	case TierDestructive:
		server, all, fallback, key = p.Servers[serverName].DefaultDestructive, p.DefaultDestructive, ActionDeny, "default_destructive"
	default:
		return ActionDeny, source{rule: "tier"}
	}
	switch {
	case server != "":
		return server, written("policy.servers."+key, key, serverTable(serverName))
	case all != "":
		return all, written("policy."+key, key, "[policy]")
	}
	return fallback, source{
		rule:           "built_in." + key,
		setting:        "the built-in " + key + ", as config.toml sets none",
		builtInDefault: true,
	}
}

// ConfirmStatus describes the outcome of an elicitation confirmation check.
type ConfirmStatus int

const (
	// ConfirmApproved indicates the user explicitly confirmed the tool call.
	ConfirmApproved ConfirmStatus = iota
	// ConfirmNeedsInput indicates the handler must return Outcome.Result to elicit confirmation.
	ConfirmNeedsInput
	// ConfirmDenied indicates confirmation was rejected, expired, invalid, or unsupported.
	ConfirmDenied
)

// ConfirmOutcome pairs a confirmation status with an optional MCP CallToolResult.
type ConfirmOutcome struct {
	Status ConfirmStatus
	Result *mcp.CallToolResult
}

// ConfirmerOptions configures HMAC token signing, expiry, and nonce tracking.
type ConfirmerOptions struct {
	SecretKey []byte        // optional 32-byte HMAC key; crypto/rand if empty
	TTL       time.Duration // default 5m
	MaxNonces int           // used states remembered for each caller, default 4096
	Now       func() time.Time
}

// Confirmer manages HMAC-signed multi-round-trip elicitation confirmations.
type Confirmer struct {
	secretKey []byte
	ttl       time.Duration
	maxNonces int
	now       func() time.Time

	mu       sync.Mutex
	consumed map[string]spentNonce
	// A state that expires no later than a nonce dropped from consumed cannot
	// be told from a used one, and is refused: passed is the latest dropped for
	// having expired, evicted the latest dropped to make room, by caller.
	passed  time.Time
	evicted map[string]time.Time
	latest  time.Time // the latest of all of those
}

type spentNonce struct {
	caller string
	exp    time.Time
}

// NewConfirmer constructs a Confirmer with random HMAC key fallback and safe defaults.
func NewConfirmer(opts ConfirmerOptions) *Confirmer {
	key := bytes.Clone(opts.SecretKey)
	if len(key) == 0 {
		key = mustRandomBytes(confirmKeyBytes)
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = defaultConfirmTTL
	}
	maxNonces := opts.MaxNonces
	if maxNonces <= 0 {
		maxNonces = defaultMaxNonces
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Confirmer{
		secretKey: key,
		ttl:       ttl,
		maxNonces: maxNonces,
		now:       now,
		consumed:  make(map[string]spentNonce),
		evicted:   make(map[string]time.Time),
	}
}

// Subject is the call an approval belongs to. An approval fits no other.
type Subject struct {
	Caller string // who was asked
	Tool   string
	Hash   string // of the tool's definition
	Tier   Tier
	Args   json.RawMessage
	// Shown to the user, and no part of the approval.
	Note     string // under the question
	Override string // of the Decision, when the client cannot be asked
}

// Mint returns a state that approves s once, until it expires. It is signed
// with a key made with the Confirmer, so no other process accepts it.
func (c *Confirmer) Mint(s Subject) (string, error) {
	_, argsHash, err := canonicalArgsDigest(s.Args)
	if err != nil {
		return "", err
	}
	return c.mintToken(s, argsHash), nil
}

// Redeem checks that state was minted for s and uses it up.
func (c *Confirmer) Redeem(state string, s Subject) error {
	_, argsHash, err := canonicalArgsDigest(s.Args)
	if err != nil {
		return err
	}
	return c.verifyAndConsumeToken(state, s, argsHash)
}

// SupportsFormElicitation reports whether the calling MCP client advertises form elicitation.
func SupportsFormElicitation(req *mcp.CallToolRequest) bool {
	if req == nil {
		return false
	}
	caps := req.ClientCapabilities()
	if caps == nil || caps.Elicitation == nil {
		return false
	}
	// Per MCP spec, empty ElicitationCapabilities implies form support; URL-only disables form.
	return caps.Elicitation.Form != nil || caps.Elicitation.URL == nil
}

// CheckOrPrompt either emits an MRTR form-elicitation request (round 1) or verifies the
// HMAC-signed RequestState and user response (round 2).
func (c *Confirmer) CheckOrPrompt(req *mcp.CallToolRequest, s Subject) ConfirmOutcome {
	if req == nil || req.Params == nil {
		return deniedOutcome("confirmation failed: missing call tool request")
	}
	canonicalArgs, argsHash, err := canonicalArgsDigest(s.Args)
	if err != nil {
		return deniedOutcome("confirmation failed: invalid JSON arguments: " + err.Error())
	}

	hasState := req.Params.RequestState != ""
	hasResponses := len(req.Params.InputResponses) > 0
	if !hasState && !hasResponses {
		return c.promptRound1(req, s, canonicalArgs, argsHash)
	}
	return c.verifyRound2(req, s, argsHash)
}

func (c *Confirmer) promptRound1(req *mcp.CallToolRequest, s Subject, canonicalArgs []byte, argsHash string) ConfirmOutcome {
	tier, toolID := s.Tier, s.Tool
	if !SupportsFormElicitation(req) {
		return deniedOutcome(fmt.Sprintf(
			"tool %q (%s) requires confirmation via MCP form elicitation, which this client does not support; %s",
			toolID, tier, s.Override,
		))
	}

	token := c.mintToken(s, argsHash)
	params := &mcp.ElicitParams{
		Mode:    "form",
		Message: buildConfirmMessage(tier, toolID, canonicalArgs, s.Note),
		RequestedSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				confirmRequestKey: map[string]any{
					"type":        "boolean",
					"title":       "Confirm tool execution",
					"description": fmt.Sprintf("Set to true to approve executing %s (%s).", toolID, tier),
				},
			},
			"required": []string{confirmRequestKey},
		},
	}

	// MRTR invariant: input-required CallToolResult MUST have empty Content, nil StructuredContent, IsError false.
	return ConfirmOutcome{
		Status: ConfirmNeedsInput,
		Result: &mcp.CallToolResult{
			InputRequests: mcp.InputRequestMap{
				confirmRequestKey: params,
			},
			RequestState: token,
		},
	}
}

func (c *Confirmer) verifyRound2(req *mcp.CallToolRequest, s Subject, argsHash string) ConfirmOutcome {
	tier, toolID := s.Tier, s.Tool
	if req.Params.RequestState == "" || len(req.Params.InputResponses) == 0 {
		return deniedOutcome("confirmation failed: incomplete confirmation response")
	}
	if err := c.verifyAndConsumeToken(req.Params.RequestState, s, argsHash); err != nil {
		return deniedOutcome("confirmation failed: " + err.Error())
	}

	rawResp, ok := req.Params.InputResponses[confirmRequestKey]
	if !ok {
		return deniedOutcome("confirmation failed: missing confirm response")
	}
	elicitRes, ok := rawResp.(*mcp.ElicitResult)
	if !ok || elicitRes == nil {
		return deniedOutcome("confirmation failed: unexpected confirmation response type")
	}
	if elicitRes.Action != "accept" {
		return deniedOutcome(fmt.Sprintf("tool %q (%s) confirmation %s by user", toolID, tier, elicitRes.Action))
	}
	approved, ok := elicitRes.Content[confirmRequestKey].(bool)
	if !ok || !approved {
		return deniedOutcome(fmt.Sprintf("tool %q (%s) was not confirmed", toolID, tier))
	}
	return ConfirmOutcome{Status: ConfirmApproved}
}

func (c *Confirmer) mintToken(s Subject, argsHash string) string {
	expStr := strconv.FormatInt(c.now().Add(c.ttl).Unix(), 10)
	nonce := hex.EncodeToString(mustRandomBytes(confirmNonceBytes))
	c.mu.Lock()
	sig := hex.EncodeToString(computeMAC(c.keyLocked(), s, argsHash, expStr, nonce))
	c.mu.Unlock()
	return confirmTokenVersion + "." + expStr + "." + nonce + "." + sig
}

func (c *Confirmer) verifyAndConsumeToken(token string, s Subject, argsHash string) error {
	parts := strings.Split(token, ".")
	if len(parts) != 4 || parts[0] != confirmTokenVersion {
		return errors.New("malformed request state")
	}
	expStr, nonce, sigHex := parts[1], parts[2], parts[3]

	expUnix, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil {
		return errors.New("invalid request state expiration")
	}
	if len(nonce) != confirmNonceBytes*2 {
		return errors.New("invalid request state nonce")
	}
	if _, err := hex.DecodeString(nonce); err != nil {
		return errors.New("invalid request state nonce")
	}

	sigBytes, err := hex.DecodeString(sigHex)
	if err != nil || len(sigBytes) != sha256.Size {
		return errors.New("invalid request state signature")
	}
	// One lock from the key to the nonce: a new key in between would empty the
	// used set after a used state's signature had passed.
	c.mu.Lock()
	defer c.mu.Unlock()
	expectedMAC := computeMAC(c.keyLocked(), s, argsHash, expStr, nonce)
	if !hmac.Equal(sigBytes, expectedMAC) {
		return errors.New("this approval does not fit this call: it was given to another session, " +
			"for other arguments, for another definition of the tool, or before a restart; call again to be asked again")
	}

	now := c.now()
	exp := time.Unix(expUnix, 0)
	// A state never expires more than a lifetime from now, unless the clock was
	// set back since it was made.
	if !now.Before(exp) || exp.After(now.Add(c.ttl)) {
		return errors.New("confirmation request expired")
	}
	return c.consumeNonceLocked(s.Caller, nonce, now, exp)
}

func (c *Confirmer) consumeNonceLocked(caller, nonce string, now, exp time.Time) error {
	c.forgetExpiredLocked(now)
	if _, exists := c.consumed[nonce]; exists {
		return errors.New("confirmation request already used")
	}
	if !exp.After(c.passed) || !exp.After(c.evicted[caller]) {
		return errors.New("confirmation request can no longer be checked for reuse; call again to be asked again")
	}
	c.makeRoomLocked(caller)
	c.consumed[nonce] = spentNonce{caller: caller, exp: exp}
	return nil
}

func (c *Confirmer) forgetExpiredLocked(now time.Time) {
	// The same !now.Before(exp) boundary as verifyAndConsumeToken, so an
	// unexpired nonce can never be dropped and replayed within the same second.
	for n, spent := range c.consumed {
		if !now.Before(spent.exp) {
			delete(c.consumed, n)
			c.passLocked(spent.exp)
		}
	}
	for caller, exp := range c.evicted {
		if !now.Before(exp) {
			delete(c.evicted, caller)
			c.passLocked(exp)
		}
	}
}

func (c *Confirmer) passLocked(exp time.Time) {
	if exp.After(c.passed) {
		c.passed = exp
	}
	if exp.After(c.latest) {
		c.latest = exp
	}
}

// makeRoomLocked drops the caller's oldest nonce when the caller has as many as
// are kept, so that one caller never voids another's states.
func (c *Confirmer) makeRoomLocked(caller string) {
	var oldest string
	var oldestExp time.Time
	n := 0
	for nonce, spent := range c.consumed {
		if spent.caller != caller {
			continue
		}
		if n == 0 || spent.exp.Before(oldestExp) {
			oldest, oldestExp = nonce, spent.exp
		}
		n++
	}
	if n < c.maxNonces {
		return
	}
	delete(c.consumed, oldest)
	if oldestExp.After(c.evicted[caller]) {
		c.evicted[caller] = oldestExp
	}
	if oldestExp.After(c.latest) {
		c.latest = oldestExp
	}
}

// keyLocked is the signing key. A dropped nonce expiring more than a lifetime from
// now means the clock was set back, and would have every new state refused
// until it caught up. A new key voids all states instead, used or not.
func (c *Confirmer) keyLocked() []byte {
	if c.latest.After(c.now().Add(c.ttl)) {
		c.secretKey = mustRandomBytes(confirmKeyBytes)
		clear(c.consumed)
		clear(c.evicted)
		c.passed, c.latest = time.Time{}, time.Time{}
	}
	return c.secretKey
}

func computeMAC(key []byte, s Subject, argsHash, expStr, nonce string) []byte {
	// Encoded as a list, so no field can run into the next. Strings always encode.
	payload, _ := json.Marshal([]string{confirmTokenVersion, s.Caller, string(s.Tier), s.Tool, s.Hash, argsHash, expStr, nonce})
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(payload)
	return mac.Sum(nil)
}

func canonicalArgsDigest(raw json.RawMessage) ([]byte, string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		canonical := []byte("{}")
		sum := sha256.Sum256(canonical)
		return canonical, hex.EncodeToString(sum[:]), nil
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, "", err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, "", errors.New("trailing data after JSON value")
	}
	if err := CheckRepeatedKeys(trimmed); err != nil {
		return nil, "", err
	}

	canonical, err := json.Marshal(v)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(canonical)
	return canonical, hex.EncodeToString(sum[:]), nil
}

// CheckRepeatedKeys reports a key given twice in one object, at any depth. A
// person shown such arguments may read another value than the server does. raw
// must be valid JSON or empty.
func CheckRepeatedKeys(raw json.RawMessage) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return checkValueKeys(dec)
}

func checkValueKeys(dec *json.Decoder) error {
	token, err := dec.Token()
	if err != nil {
		return err
	}
	open, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	seen := map[json.Token]bool{}
	for dec.More() {
		if open == '{' {
			key, err := dec.Token()
			if err != nil {
				return err
			}
			if seen[key] {
				return fmt.Errorf("repeated key %q", key)
			}
			seen[key] = true
		}
		if err := checkValueKeys(dec); err != nil {
			return err
		}
	}
	_, err = dec.Token()
	return err
}

func buildConfirmMessage(tier Tier, toolID string, canonicalArgs []byte, note string) string {
	preview := string(canonicalArgs)
	if len(preview) > confirmMsgArgsPreview {
		preview = utf8Prefix(preview, confirmMsgArgsPreview) + "..."
	}
	msg := fmt.Sprintf("Approve %s tool %q?\nArguments: %s", tier, toolID, preview)
	if note != "" {
		msg += "\n" + note
	}
	return msg
}

func deniedOutcome(msg string) ConfirmOutcome {
	return ConfirmOutcome{
		Status: ConfirmDenied,
		Result: &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{
				&mcp.TextContent{Text: msg},
			},
		},
	}
}

func mustRandomBytes(n int) []byte {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic("crypto/rand failed: " + err.Error())
	}
	return b
}

func utf8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}
