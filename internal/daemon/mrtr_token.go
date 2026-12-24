package daemon

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	mrtrTokenVersion = "mrtr1"
	mrtrTokenPrefix  = mrtrTokenVersion + "."
	mrtrStateIDBytes = 16
)

type mrtrInputKind int

const (
	mrtrInputAny mrtrInputKind = iota
	mrtrInputElicit
	mrtrInputSampling
	mrtrInputRoots
)

type mrtrCallMeta struct {
	method     string
	poolKey    string
	serverName string
	targetKey  string
	argsHash   string
	defHash    string // of the tool's definition, held to it only when confirmed
}

// continuationError refuses what a caller sent to continue a call. A server's
// request that is not valid is invalid params too, and is not marked.
func continuationError(msg string) error {
	return &mrtrProtocolError{rpcErr: &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: msg}, continuation: true}
}

type mrtrProtocolError struct {
	rpcErr       *jsonrpc.Error
	continuation bool
}

func (e *mrtrProtocolError) Error() string { return e.rpcErr.Error() }
func (e *mrtrProtocolError) Unwrap() error { return e.rpcErr }

func wrapMRTRRPCError(err error) error {
	if err == nil {
		return nil
	}
	var existing *mrtrProtocolError
	if errors.As(err, &existing) {
		return err
	}
	var rpcErr *jsonrpc.Error
	if errors.As(err, &rpcErr) && rpcErr != nil {
		return &mrtrProtocolError{rpcErr: rpcErr}
	}
	return err
}

func unwrapMRTRProtocolError(err error) (*jsonrpc.Error, bool) {
	var me *mrtrProtocolError
	if errors.As(err, &me) && me != nil && me.rpcErr != nil {
		return me.rpcErr, true
	}
	return nil, false
}

func isMRTRToken(state string) bool {
	return strings.HasPrefix(state, mrtrTokenPrefix)
}

func (b *mrtrBroker) mintTokenLocked(meta mrtrCallMeta) (token, stateID string, expiresAt time.Time, err error) {
	var rawID [mrtrStateIDBytes]byte
	if _, err := rand.Read(rawID[:]); err != nil {
		return "", "", time.Time{}, fmt.Errorf("generate MRTR state id: %w", err)
	}
	stateID = hex.EncodeToString(rawID[:])
	expiresAt = b.now().Add(b.ttl)
	expStr := strconv.FormatInt(expiresAt.Unix(), 10)
	sigHex := hex.EncodeToString(b.computeMAC(meta, expStr, stateID))
	token = mrtrTokenPrefix + expStr + "." + stateID + "." + sigHex
	return token, stateID, expiresAt, nil
}

func (b *mrtrBroker) computeMAC(meta mrtrCallMeta, expStr, stateID string) []byte {
	sessionID := ""
	if b.bridge != nil {
		sessionID = b.bridge.sessionID
	}
	payload := strings.Join([]string{
		mrtrTokenVersion,
		sessionID,
		meta.method,
		meta.serverName,
		meta.targetKey,
		meta.argsHash,
		expStr,
		stateID,
	}, "|")
	mac := hmac.New(sha256.New, b.secret)
	_, _ = mac.Write([]byte(payload))
	return mac.Sum(nil)
}

func parseMRTRTokenParts(token string) (expStr, stateID string, expUnix int64, sigBytes []byte, err error) {
	parts := strings.Split(token, ".")
	if len(parts) != 4 || parts[0] != mrtrTokenVersion {
		return "", "", 0, nil, errors.New("malformed MRTR request state")
	}
	expStr, stateID, sigHex := parts[1], parts[2], parts[3]

	expUnix, err = strconv.ParseInt(expStr, 10, 64)
	if err != nil {
		return "", "", 0, nil, errors.New("invalid MRTR state expiration")
	}
	if len(stateID) != mrtrStateIDBytes*2 {
		return "", "", 0, nil, errors.New("invalid MRTR state identifier")
	}
	if _, err := hex.DecodeString(stateID); err != nil {
		return "", "", 0, nil, errors.New("invalid MRTR state identifier")
	}
	sigBytes, err = hex.DecodeString(sigHex)
	if err != nil || len(sigBytes) != sha256.Size {
		return "", "", 0, nil, errors.New("invalid MRTR state signature")
	}
	return expStr, stateID, expUnix, sigBytes, nil
}

func (b *mrtrBroker) parseAndVerifyToken(token string, meta mrtrCallMeta) (string, error) {
	expStr, stateID, expUnix, sigBytes, err := parseMRTRTokenParts(token)
	if err != nil {
		return "", err
	}
	if !hmac.Equal(sigBytes, b.computeMAC(meta, expStr, stateID)) {
		return "", errors.New("MRTR state signature mismatch")
	}
	if !b.now().Before(time.Unix(expUnix, 0)) {
		return "", errors.New("MRTR continuation expired")
	}
	return stateID, nil
}

func (b *mrtrBroker) verifyTokenForConfirmBypass(token string, meta mrtrCallMeta) (bool, error) {
	if b == nil {
		return false, errors.New("MRTR broker unavailable")
	}
	stateID, err := b.parseAndVerifyToken(token, meta)
	if err != nil {
		return false, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false, errors.New("session is closed")
	}
	b.pruneExpiredLocked(b.now())
	entry, ok := b.pending[stateID]
	if !ok || !entry.sameCall(meta) {
		return false, errors.New("MRTR continuation not found or already used")
	}
	if entry.outdated(meta) {
		b.dropLocked(stateID, entry)
		return false, errors.New("the tool's definition changed since it was confirmed; call again to be asked again")
	}
	return entry.hubConfirmed, nil
}

// sameCall reports whether meta names the call that e continues.
func (e *mrtrPendingEntry) sameCall(meta mrtrCallMeta) bool {
	meta.defHash = e.meta.defHash
	return e.meta == meta
}

// outdated reports whether e carries an approval of another definition. A call
// nobody confirmed is not tied to the definition it started under.
func (e *mrtrPendingEntry) outdated(meta mrtrCallMeta) bool {
	return e.hubConfirmed && e.meta.defHash != meta.defHash
}

func (b *mrtrBroker) abortByToken(token string) {
	if b == nil || !isMRTRToken(token) {
		return
	}
	expStr, stateID, _, sigBytes, err := parseMRTRTokenParts(token)
	if err != nil {
		return
	}
	b.mu.Lock()
	entry, ok := b.pending[stateID]
	if ok && hmac.Equal(sigBytes, b.computeMAC(entry.meta, expStr, stateID)) {
		b.dropLocked(stateID, entry)
	}
	b.mu.Unlock()
}

func (b *mrtrBroker) dropLocked(stateID string, entry *mrtrPendingEntry) {
	delete(b.pending, stateID)
	if entry.call != nil {
		b.removeActiveSuspendedLocked(entry.call)
		b.terminateSuspendedLocked(entry.call, context.Canceled)
	}
}

func (b *mrtrBroker) consumeToken(token string, meta mrtrCallMeta) (*mrtrPendingEntry, *mrtrStep, error) {
	if b == nil {
		return nil, nil, errors.New("MRTR broker unavailable")
	}
	stateID, err := b.parseAndVerifyToken(token, meta)
	if err != nil {
		return nil, nil, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, nil, errors.New("session is closed")
	}
	now := b.now()
	b.pruneExpiredLocked(now)

	entry, ok := b.pending[stateID]
	if !ok {
		return nil, nil, errors.New("MRTR continuation not found, expired, or already used")
	}
	delete(b.pending, stateID)

	if !now.Before(entry.expiresAt) || !entry.sameCall(meta) || entry.outdated(meta) {
		if entry.call != nil {
			b.removeActiveSuspendedLocked(entry.call)
			b.terminateSuspendedLocked(entry.call, errors.New("MRTR continuation expired"))
		}
		return nil, nil, errors.New("MRTR continuation expired")
	}

	var step *mrtrStep
	if entry.call != nil {
		if entry.call.timer != nil {
			entry.call.timer.Stop()
			entry.call.timer = nil
		}
		entry.call.stateID = ""
		step = entry.call.activeReq
		entry.call.activeReq = nil
	}
	return entry, step, nil
}

//nolint:staticcheck // SA1019: converting legacy CreateMessageParams during SEP-2577 deprecation window
func createMessageToWithTools(p *mcp.CreateMessageParams) *mcp.CreateMessageWithToolsParams {
	if p == nil {
		//nolint:staticcheck // SA1019: constructing non-nil CreateMessageWithToolsParams
		return &mcp.CreateMessageWithToolsParams{Messages: []*mcp.SamplingMessageV2{}}
	}
	//nolint:staticcheck // SA1019: converting SamplingMessage to SamplingMessageV2
	msgs := make([]*mcp.SamplingMessageV2, 0, len(p.Messages))
	for _, m := range p.Messages {
		if m == nil {
			continue
		}
		var content []mcp.Content
		if m.Content != nil {
			content = []mcp.Content{m.Content}
		}
		//nolint:staticcheck // SA1019: converting SamplingMessage to SamplingMessageV2
		msgs = append(msgs, &mcp.SamplingMessageV2{
			Content: content,
			Role:    m.Role,
		})
	}
	//nolint:staticcheck // SA1019: constructing CreateMessageWithToolsParams
	return &mcp.CreateMessageWithToolsParams{
		Meta:             maps.Clone(p.Meta),
		IncludeContext:   p.IncludeContext,
		MaxTokens:        p.MaxTokens,
		Messages:         msgs,
		Metadata:         p.Metadata,
		ModelPreferences: p.ModelPreferences,
		StopSequences:    slices.Clone(p.StopSequences),
		SystemPrompt:     p.SystemPrompt,
		Temperature:      p.Temperature,
	}
}

//nolint:staticcheck // SA1019: converting legacy CreateMessageResult during SEP-2577 deprecation window
func createMessageResultToWithTools(r *mcp.CreateMessageResult) *mcp.CreateMessageWithToolsResult {
	if r == nil {
		return nil
	}
	var content []mcp.Content
	if r.Content != nil {
		content = []mcp.Content{r.Content}
	}
	//nolint:staticcheck // SA1019: constructing CreateMessageWithToolsResult during SEP-2577 deprecation window
	return &mcp.CreateMessageWithToolsResult{
		Meta:       maps.Clone(r.Meta),
		Content:    content,
		Model:      r.Model,
		Role:       r.Role,
		StopReason: r.StopReason,
	}
}

func classifyInputRequestKind(ir mcp.InputRequest) mrtrInputKind {
	switch ir.(type) {
	case *mcp.ElicitParams:
		return mrtrInputElicit
	//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
	case *mcp.CreateMessageParams, *mcp.CreateMessageWithToolsParams:
		return mrtrInputSampling
	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
	case *mcp.ListRootsParams:
		return mrtrInputRoots
	default:
		return mrtrInputAny
	}
}

func matchesInputResponseKind(resp mcp.InputResponse, want mrtrInputKind) bool {
	if resp == nil {
		return false
	}
	switch want {
	case mrtrInputElicit:
		r, ok := resp.(*mcp.ElicitResult)
		return ok && r != nil
	case mrtrInputSampling:
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
		if r, ok := resp.(*mcp.CreateMessageWithToolsResult); ok && r != nil {
			return true
		}
		//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
		r, ok := resp.(*mcp.CreateMessageResult)
		return ok && r != nil
	case mrtrInputRoots:
		//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
		r, ok := resp.(*mcp.ListRootsResult)
		return ok && r != nil
	default:
		return true
	}
}

func validateSingleSuspendedResponse(
	inResp mcp.InputResponseMap,
	want mrtrInputKind,
) (mcp.InputResponse, error) {
	raw, ok := inResp[mrtrSuspendedInputKey]
	if !ok || !matchesInputResponseKind(raw, want) {
		return nil, continuationError("missing or invalid MRTR input response")
	}
	return raw, nil
}

func validateNativeResponses(
	inResp mcp.InputResponseMap,
	expectedKinds map[string]mrtrInputKind,
) (mcp.InputResponseMap, error) {
	if len(expectedKinds) == 0 {
		return nil, nil
	}
	out := make(mcp.InputResponseMap, len(expectedKinds))
	for _, id := range slices.Sorted(maps.Keys(expectedKinds)) {
		raw, ok := inResp[id]
		if !ok || !matchesInputResponseKind(raw, expectedKinds[id]) {
			return nil, continuationError(fmt.Sprintf("missing or invalid MRTR input response for %q", id))
		}
		out[id] = raw
	}
	return out, nil
}

func callToolResultNeedsInput(res *mcp.CallToolResult) bool {
	return res != nil && (res.NeedsInput() || res.InputRequests != nil || res.RequestState != "")
}

func readResourceResultNeedsInput(res *mcp.ReadResourceResult) bool {
	return res != nil && (res.NeedsInput() || res.InputRequests != nil || res.RequestState != "")
}

func getPromptResultNeedsInput(res *mcp.GetPromptResult) bool {
	return res != nil && (res.NeedsInput() || res.InputRequests != nil || res.RequestState != "")
}

func canonicalJSONHash(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		sum := sha256.Sum256([]byte("{}"))
		return hex.EncodeToString(sum[:])
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		sum := sha256.Sum256(trimmed)
		return hex.EncodeToString(sum[:])
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		sum := sha256.Sum256(trimmed)
		return hex.EncodeToString(sum[:])
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		sum := sha256.Sum256(trimmed)
		return hex.EncodeToString(sum[:])
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:])
}

func canonicalStringMapHash(m map[string]string) string {
	if len(m) == 0 {
		sum := sha256.Sum256([]byte("{}"))
		return hex.EncodeToString(sum[:])
	}
	encoded, err := json.Marshal(m)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}
