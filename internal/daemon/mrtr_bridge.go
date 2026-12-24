package daemon

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	defaultMRTRTTL           = 5 * time.Minute
	maxPendingMRTRPerSession = 64
	mrtrSuspendedInputKey    = "input"
	mrtrConfirmKeyPrefix     = "confirm_"
)

type mrtrPendingKind int

const (
	mrtrKindNative mrtrPendingKind = iota + 1
	mrtrKindSuspended
)

type nativeMRTRPhase int

const (
	nativePhaseForwardUpstream nativeMRTRPhase = iota + 1
	nativePhaseConfirmSampling
)

type mrtrStep struct {
	inputReq mcp.InputRequest
	kind     mrtrInputKind
	respCh   chan mrtrStepResponse
}

type mrtrStepResponse struct {
	resp mcp.InputResponse
	err  error
}

type mrtrFinalResult struct {
	res any
	err error
}

type suspendedCall struct {
	id           uint64
	meta         mrtrCallMeta
	hubConfirmed bool
	ctx          context.Context
	cancel       context.CancelFunc
	stepCh       chan *mrtrStep
	doneCh       chan mrtrFinalResult

	// Guarded by mrtrBroker.mu.
	activeReq *mrtrStep
	stateID   string
	timer     *time.Timer
	finished  bool
}

type mrtrPendingEntry struct {
	stateID      string
	kind         mrtrPendingKind
	meta         mrtrCallMeta
	hubConfirmed bool
	expiresAt    time.Time

	// Native MRTR fields.
	phase         nativeMRTRPhase
	upstreamState string
	sanitizedReqs mcp.InputRequestMap
	confirmKeys   map[string]string
	expectedKinds map[string]mrtrInputKind

	// Suspended 2025-11-25 upstream call fields.
	call         *suspendedCall
	expectedKind mrtrInputKind
}

type mrtrBroker struct {
	bridge *downstreamBridge
	secret []byte
	ttl    time.Duration
	now    func() time.Time

	mu              sync.Mutex
	closed          bool
	nextSeq         uint64
	pending         map[string]*mrtrPendingEntry
	activeSuspended map[string][]*suspendedCall
	wg              sync.WaitGroup
}

func newMRTRBroker(
	bridge *downstreamBridge,
	secret []byte,
	ttl time.Duration,
	now func() time.Time,
) *mrtrBroker {
	if ttl <= 0 {
		ttl = defaultMRTRTTL
	}
	if now == nil {
		now = time.Now
	}
	key := bytes.Clone(secret)
	if len(key) == 0 {
		key = make([]byte, mrtrSecretBytes)
		if _, err := rand.Read(key); err != nil {
			panic("crypto/rand failed: " + err.Error())
		}
	}
	return &mrtrBroker{
		bridge:          bridge,
		secret:          key,
		ttl:             ttl,
		now:             now,
		pending:         make(map[string]*mrtrPendingEntry),
		activeSuspended: make(map[string][]*suspendedCall),
	}
}

func (b *mrtrBroker) cancelAll() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.closed = true
	calls := make(map[*suspendedCall]struct{})
	for _, entry := range b.pending {
		if entry.call != nil {
			calls[entry.call] = struct{}{}
		}
	}
	for _, list := range b.activeSuspended {
		for _, sc := range list {
			calls[sc] = struct{}{}
		}
	}
	clear(b.pending)
	clear(b.activeSuspended)
	for sc := range calls {
		b.terminateSuspendedLocked(sc, context.Canceled)
	}
	b.mu.Unlock()
}

func (b *mrtrBroker) waitClosed() {
	if b == nil {
		return
	}
	b.wg.Wait()
}

func (b *mrtrBroker) terminateSuspendedLocked(sc *suspendedCall, err error) {
	if sc == nil {
		return
	}
	sc.finished = true
	sc.stateID = ""
	if sc.timer != nil {
		sc.timer.Stop()
		sc.timer = nil
	}
	if sc.activeReq != nil {
		select {
		case sc.activeReq.respCh <- mrtrStepResponse{err: err}:
		default:
		}
		sc.activeReq = nil
	}
	if sc.cancel != nil {
		sc.cancel()
	}
}

func (b *mrtrBroker) removeActiveSuspendedLocked(sc *suspendedCall) {
	list := b.activeSuspended[sc.meta.poolKey]
	for i, item := range list {
		if item == sc {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(b.activeSuspended, sc.meta.poolKey)
	} else {
		b.activeSuspended[sc.meta.poolKey] = list
	}
}

func (b *mrtrBroker) pruneExpiredLocked(now time.Time) {
	for id, entry := range b.pending {
		if !now.Before(entry.expiresAt) {
			delete(b.pending, id)
			if entry.call != nil {
				b.removeActiveSuspendedLocked(entry.call)
				b.terminateSuspendedLocked(entry.call, errors.New("MRTR continuation expired"))
			}
		}
	}
}

func (b *mrtrBroker) totalActiveSlotsLocked() int {
	total := len(b.pending)
	for _, list := range b.activeSuspended {
		for _, sc := range list {
			if sc.stateID == "" {
				total++
			}
		}
	}
	return total
}

func (b *mrtrBroker) storeNativeEntry(
	meta mrtrCallMeta,
	hubConfirmed bool,
	phase nativeMRTRPhase,
	upstreamState string,
	sanitizedReqs mcp.InputRequestMap,
	confirmKeys map[string]string,
	expectedKinds map[string]mrtrInputKind,
) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return "", errors.New("session is closed")
	}
	b.pruneExpiredLocked(b.now())
	if b.totalActiveSlotsLocked() >= maxPendingMRTRPerSession {
		return "", &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: "too many pending multi-round-trip requests for session",
		}
	}
	token, stateID, expiresAt, err := b.mintTokenLocked(meta)
	if err != nil {
		return "", err
	}
	b.pending[stateID] = &mrtrPendingEntry{
		stateID:       stateID,
		kind:          mrtrKindNative,
		meta:          meta,
		hubConfirmed:  hubConfirmed,
		expiresAt:     expiresAt,
		phase:         phase,
		upstreamState: upstreamState,
		sanitizedReqs: sanitizedReqs,
		confirmKeys:   confirmKeys,
		expectedKinds: expectedKinds,
	}
	return token, nil
}

func (b *mrtrBroker) startSuspendedCall(meta mrtrCallMeta, hubConfirmed bool) (*suspendedCall, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, errors.New("session is closed")
	}
	b.pruneExpiredLocked(b.now())
	if b.totalActiveSlotsLocked() >= maxPendingMRTRPerSession {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: "too many pending multi-round-trip requests for session",
		}
	}

	b.nextSeq++
	parent := context.Background()
	if b.bridge != nil && b.bridge.ctx != nil {
		parent = b.bridge.ctx
	}
	workCtx, workCancel := context.WithCancel(parent)
	sc := &suspendedCall{
		id:           b.nextSeq,
		meta:         meta,
		hubConfirmed: hubConfirmed,
		ctx:          workCtx,
		cancel:       workCancel,
		stepCh:       make(chan *mrtrStep),
		doneCh:       make(chan mrtrFinalResult, 1),
	}
	b.activeSuspended[meta.poolKey] = append(b.activeSuspended[meta.poolKey], sc)
	b.wg.Add(1)
	return sc, nil
}

func (b *mrtrBroker) parkSuspended(sc *suspendedCall, step *mrtrStep) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || sc.finished {
		return "", errors.New("session is closed")
	}
	b.pruneExpiredLocked(b.now())
	// sc is already counted in totalActiveSlotsLocked when sc.stateID == "".
	if b.totalActiveSlotsLocked() > maxPendingMRTRPerSession {
		return "", &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: "too many pending multi-round-trip requests for session",
		}
	}
	token, stateID, expiresAt, err := b.mintTokenLocked(sc.meta)
	if err != nil {
		return "", err
	}
	sc.stateID = stateID
	sc.activeReq = step
	sc.timer = time.AfterFunc(b.ttl, func() {
		b.expireSuspended(sc, stateID)
	})
	b.pending[stateID] = &mrtrPendingEntry{
		stateID:      stateID,
		kind:         mrtrKindSuspended,
		meta:         sc.meta,
		hubConfirmed: sc.hubConfirmed,
		expiresAt:    expiresAt,
		call:         sc,
		expectedKind: step.kind,
	}
	return token, nil
}

func (b *mrtrBroker) expireSuspended(sc *suspendedCall, stateID string) {
	b.mu.Lock()
	if sc.finished || sc.stateID != stateID {
		b.mu.Unlock()
		return
	}
	delete(b.pending, stateID)
	b.removeActiveSuspendedLocked(sc)
	b.terminateSuspendedLocked(sc, errors.New("MRTR continuation expired"))
	b.mu.Unlock()
}

func (b *mrtrBroker) finishSuspended(sc *suspendedCall) {
	b.mu.Lock()
	if sc.stateID != "" {
		delete(b.pending, sc.stateID)
	}
	b.removeActiveSuspendedLocked(sc)
	b.terminateSuspendedLocked(sc, context.Canceled)
	b.mu.Unlock()
}

func (b *mrtrBroker) requestInput(
	ctx context.Context,
	poolKey string,
	inputReq mcp.InputRequest,
) (mcp.InputResponse, error) {
	if b == nil {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "MRTR broker unavailable"}
	}
	sc, err := b.findSuspendedForCallback(poolKey)
	if err != nil {
		return nil, err
	}
	step := &mrtrStep{
		inputReq: inputReq,
		kind:     classifyInputRequestKind(inputReq),
		respCh:   make(chan mrtrStepResponse, 1),
	}

	select {
	case sc.stepCh <- step:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-sc.ctx.Done():
		return nil, sc.ctx.Err()
	}

	select {
	case out := <-step.respCh:
		return out.resp, out.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-sc.ctx.Done():
		return nil, sc.ctx.Err()
	}
}

func (b *mrtrBroker) findSuspendedForCallback(poolKey string) (*suspendedCall, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, context.Canceled
	}
	list := b.activeSuspended[poolKey]
	if len(list) == 1 && !list[0].finished {
		return list[0], nil
	}
	var running *suspendedCall
	count := 0
	for _, sc := range list {
		if !sc.finished && sc.activeReq == nil {
			running = sc
			count++
		}
	}
	if count == 1 {
		return running, nil
	}
	return nil, &jsonrpc.Error{
		Code:    jsonrpc.CodeInvalidRequest,
		Message: "cannot bridge server-initiated request to 2026-07-28 client without an unambiguous active call",
	}
}

func (b *mrtrBroker) enterCallIfPresent(callCtx context.Context, poolKey string) func() {
	if b == nil || b.bridge == nil {
		return func() {}
	}
	return b.bridge.enterServerCall(callCtx, poolKey)
}

func invokeWithoutMRTR[R any](
	callCtx context.Context,
	opts pool.CallOptions,
	invoke func(ctx context.Context, opts pool.CallOptions) (R, error),
	extractNeedsInput func(R) (mcp.InputRequestMap, string, bool),
) (R, error) {
	var zero R
	res, err := invoke(callCtx, opts)
	if err != nil {
		return zero, err
	}
	if reqs, state, needs := extractNeedsInput(res); needs || len(reqs) > 0 || state != "" {
		return zero, wrapMRTRRPCError(&jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidRequest,
			Message: "upstream requested unsupported multi-round-trip input for this session",
		})
	}
	return res, nil
}

func execMRTR[R any](
	callCtx context.Context,
	broker *mrtrBroker,
	u *pool.Upstream,
	meta mrtrCallMeta,
	hubConfirmed bool,
	reqState string,
	inResp mcp.InputResponseMap,
	baseOpts pool.CallOptions,
	clientCaps *mcp.ClientCapabilities,
	invoke func(ctx context.Context, opts pool.CallOptions) (R, error),
	makeNeedsInput func(reqs mcp.InputRequestMap, state string) R,
	extractNeedsInput func(R) (mcp.InputRequestMap, string, bool),
) (R, bool, error) {
	var zero R
	if reqState != "" || len(inResp) > 0 {
		if broker == nil || !isMRTRToken(reqState) {
			return zero, false, wrapMRTRRPCError(invalidParamsError("invalid MRTR continuation state"))
		}
		return resumeMRTR(callCtx, broker, meta, reqState, inResp, baseOpts, clientCaps, invoke, makeNeedsInput, extractNeedsInput)
	}

	if u == nil || u.Scope() != pool.ScopeSession {
		res, err := invokeWithoutMRTR(callCtx, pool.CallOptions{Progress: baseOpts.Progress}, invoke, extractNeedsInput)
		return res, false, err
	}
	if broker == nil || broker.bridge == nil || !broker.bridge.isModernProtocol() {
		release := broker.enterCallIfPresent(callCtx, meta.poolKey)
		defer release()
		res, err := invokeWithoutMRTR(callCtx, baseOpts, invoke, extractNeedsInput)
		return res, false, err
	}

	if upstreamUsesNativeMRTR(u) {
		release := broker.bridge.enterServerCall(callCtx, meta.poolKey)
		defer release()
		res, err := invoke(callCtx, baseOpts)
		if err != nil {
			return zero, false, err
		}
		if reqs, upState, needs := extractNeedsInput(res); needs || len(reqs) > 0 || upState != "" {
			return handleNativeNeedsInput(broker, meta, hubConfirmed, upState, reqs, clientCaps, makeNeedsInput)
		}
		return res, false, nil
	}

	return startSuspendedMRTR(callCtx, broker, meta, hubConfirmed, baseOpts, clientCaps, invoke, makeNeedsInput, extractNeedsInput)
}

func startSuspendedMRTR[R any](
	callCtx context.Context,
	broker *mrtrBroker,
	meta mrtrCallMeta,
	hubConfirmed bool,
	baseOpts pool.CallOptions,
	clientCaps *mcp.ClientCapabilities,
	invoke func(ctx context.Context, opts pool.CallOptions) (R, error),
	makeNeedsInput func(reqs mcp.InputRequestMap, state string) R,
	extractNeedsInput func(R) (mcp.InputRequestMap, string, bool),
) (R, bool, error) {
	var zero R
	sc, err := broker.startSuspendedCall(meta, hubConfirmed)
	if err != nil {
		return zero, false, wrapMRTRRPCError(err)
	}
	go func() {
		defer broker.wg.Done()
		res, callErr := invoke(sc.ctx, baseOpts)
		sc.doneCh <- mrtrFinalResult{res: res, err: callErr}
	}()
	return waitSuspendedMRTR(callCtx, broker, sc, clientCaps, makeNeedsInput, extractNeedsInput)
}

func waitSuspendedMRTR[R any](
	callCtx context.Context,
	broker *mrtrBroker,
	sc *suspendedCall,
	clientCaps *mcp.ClientCapabilities,
	makeNeedsInput func(reqs mcp.InputRequestMap, state string) R,
	extractNeedsInput func(R) (mcp.InputRequestMap, string, bool),
) (R, bool, error) {
	var zero R
	release := broker.bridge.enterServerCall(callCtx, sc.meta.poolKey)
	defer release()

	select {
	case final := <-sc.doneCh:
		broker.finishSuspended(sc)
		if final.err != nil {
			return zero, false, final.err
		}
		typed, _ := final.res.(R)
		if reqs, upState, needs := extractNeedsInput(typed); needs || len(reqs) > 0 || upState != "" {
			return handleNativeNeedsInput(broker, sc.meta, sc.hubConfirmed, upState, reqs, clientCaps, makeNeedsInput)
		}
		return typed, false, nil
	case step := <-sc.stepCh:
		token, err := broker.parkSuspended(sc, step)
		if err != nil {
			step.respCh <- mrtrStepResponse{err: err}
			broker.finishSuspended(sc)
			return zero, false, wrapMRTRRPCError(err)
		}
		return makeNeedsInput(mcp.InputRequestMap{mrtrSuspendedInputKey: step.inputReq}, token), true, nil
	case <-callCtx.Done():
		broker.finishSuspended(sc)
		return zero, false, callCtx.Err()
	}
}

func resumeMRTR[R any](
	callCtx context.Context,
	broker *mrtrBroker,
	meta mrtrCallMeta,
	reqState string,
	inResp mcp.InputResponseMap,
	baseOpts pool.CallOptions,
	clientCaps *mcp.ClientCapabilities,
	invoke func(ctx context.Context, opts pool.CallOptions) (R, error),
	makeNeedsInput func(reqs mcp.InputRequestMap, state string) R,
	extractNeedsInput func(R) (mcp.InputRequestMap, string, bool),
) (R, bool, error) {
	var zero R
	entry, step, err := broker.consumeToken(reqState, meta)
	if err != nil {
		return zero, false, wrapMRTRRPCError(invalidParamsError("invalid MRTR continuation: " + err.Error()))
	}

	if entry.kind == mrtrKindSuspended {
		resp, valErr := validateSingleSuspendedResponse(inResp, entry.expectedKind)
		if valErr != nil {
			broker.finishSuspended(entry.call)
			return zero, false, wrapMRTRRPCError(valErr)
		}
		if step != nil {
			step.respCh <- mrtrStepResponse{resp: resp}
		}
		pool.MarkSent(callCtx) // the server has had the call since it asked
		return waitSuspendedMRTR(callCtx, broker, entry.call, clientCaps, makeNeedsInput, extractNeedsInput)
	}

	return resumeNativeMRTR(callCtx, broker, entry, inResp, baseOpts, clientCaps, invoke, makeNeedsInput, extractNeedsInput)
}

func resumeNativeMRTR[R any](
	callCtx context.Context,
	broker *mrtrBroker,
	entry *mrtrPendingEntry,
	inResp mcp.InputResponseMap,
	baseOpts pool.CallOptions,
	clientCaps *mcp.ClientCapabilities,
	invoke func(ctx context.Context, opts pool.CallOptions) (R, error),
	makeNeedsInput func(reqs mcp.InputRequestMap, state string) R,
	extractNeedsInput func(R) (mcp.InputRequestMap, string, bool),
) (R, bool, error) {
	var zero R
	if entry.phase == nativePhaseConfirmSampling {
		return advanceSamplingConfirmPhase(broker, entry, inResp, makeNeedsInput)
	}

	validated, err := validateNativeResponses(inResp, entry.expectedKinds)
	if err != nil {
		return zero, false, wrapMRTRRPCError(err)
	}

	release := broker.bridge.enterServerCall(callCtx, entry.meta.poolKey)
	defer release()

	opts := baseOpts
	opts.InputResponses = validated
	opts.RequestState = entry.upstreamState
	res, err := invoke(callCtx, opts)
	if err != nil {
		return zero, false, err
	}
	if reqs, upState, needs := extractNeedsInput(res); needs || len(reqs) > 0 || upState != "" {
		return handleNativeNeedsInput(broker, entry.meta, entry.hubConfirmed, upState, reqs, clientCaps, makeNeedsInput)
	}
	return res, false, nil
}

func advanceSamplingConfirmPhase[R any](
	broker *mrtrBroker,
	entry *mrtrPendingEntry,
	inResp mcp.InputResponseMap,
	makeNeedsInput func(reqs mcp.InputRequestMap, state string) R,
) (R, bool, error) {
	var zero R
	sortedConfirmKeys := slices.Sorted(maps.Keys(entry.confirmKeys))
	for _, confirmKey := range sortedConfirmKeys {
		raw, ok := inResp[confirmKey]
		if !ok {
			return zero, false, wrapMRTRRPCError(&jsonrpc.Error{
				Code:    jsonrpc.CodeInvalidRequest,
				Message: fmt.Sprintf("sampling request from server %q confirmation response missing", entry.meta.serverName),
			})
		}
		elicitRes, ok := raw.(*mcp.ElicitResult)
		if !ok {
			return zero, false, wrapMRTRRPCError(&jsonrpc.Error{
				Code:    jsonrpc.CodeInvalidRequest,
				Message: fmt.Sprintf("sampling request from server %q confirmation had unexpected response type", entry.meta.serverName),
			})
		}
		if err := validateSamplingConfirmResult(entry.meta.serverName, elicitRes); err != nil {
			return zero, false, wrapMRTRRPCError(err)
		}
	}

	// Re-check live sampling policy via EvaluateSampling so deny and unrecognized actions fail closed.
	if broker == nil || broker.bridge == nil || broker.bridge.d == nil {
		return zero, false, wrapMRTRRPCError(&jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidRequest,
			Message: fmt.Sprintf("sampling from server %q denied: session bridge unavailable", entry.meta.serverName),
		})
	}
	if len(sortedConfirmKeys) == 0 {
		if _, err := broker.bridge.evaluateSamplingPolicy(entry.meta.serverName, nil); err != nil {
			return zero, false, wrapMRTRRPCError(err)
		}
	} else {
		for _, confirmKey := range sortedConfirmKeys {
			origID := entry.confirmKeys[confirmKey]
			//nolint:staticcheck // SA1019: re-evaluate live sampling policy during SEP-2577 deprecation window
			cmParams, _ := entry.sanitizedReqs[origID].(*mcp.CreateMessageWithToolsParams)
			if _, err := broker.bridge.evaluateSamplingPolicy(entry.meta.serverName, cmParams); err != nil {
				return zero, false, wrapMRTRRPCError(err)
			}
		}
	}

	nextToken, err := broker.storeNativeEntry(
		entry.meta,
		entry.hubConfirmed,
		nativePhaseForwardUpstream,
		entry.upstreamState,
		nil,
		nil,
		entry.expectedKinds,
	)
	if err != nil {
		return zero, false, wrapMRTRRPCError(err)
	}
	return makeNeedsInput(entry.sanitizedReqs, nextToken), true, nil
}

func handleNativeNeedsInput[R any](
	broker *mrtrBroker,
	meta mrtrCallMeta,
	hubConfirmed bool,
	upstreamState string,
	upstreamReqs mcp.InputRequestMap,
	clientCaps *mcp.ClientCapabilities,
	makeNeedsInput func(reqs mcp.InputRequestMap, state string) R,
) (R, bool, error) {
	var zero R
	if clientCaps == nil && broker.bridge != nil {
		_, clientCaps, _ = broker.bridge.snapshotSessionAndCaps()
	}

	if len(upstreamReqs) == 0 {
		if upstreamState == "" {
			return makeNeedsInput(mcp.InputRequestMap{}, ""), true, nil
		}
		token, err := broker.storeNativeEntry(meta, hubConfirmed, nativePhaseForwardUpstream, upstreamState, nil, nil, nil)
		if err != nil {
			return zero, false, wrapMRTRRPCError(err)
		}
		return makeNeedsInput(nil, token), true, nil
	}

	sanitized, confirmReqs, confirmKeys, expectedKinds, err := broker.evaluateNativeInputRequests(
		meta.serverName, upstreamReqs, clientCaps,
	)
	if err != nil {
		return zero, false, wrapMRTRRPCError(err)
	}

	if len(confirmReqs) > 0 {
		token, err := broker.storeNativeEntry(
			meta,
			hubConfirmed,
			nativePhaseConfirmSampling,
			upstreamState,
			sanitized,
			confirmKeys,
			expectedKinds,
		)
		if err != nil {
			return zero, false, wrapMRTRRPCError(err)
		}
		return makeNeedsInput(confirmReqs, token), true, nil
	}

	token, err := broker.storeNativeEntry(
		meta,
		hubConfirmed,
		nativePhaseForwardUpstream,
		upstreamState,
		nil,
		nil,
		expectedKinds,
	)
	if err != nil {
		return zero, false, wrapMRTRRPCError(err)
	}
	return makeNeedsInput(sanitized, token), true, nil
}

func (b *mrtrBroker) evaluateNativeInputRequests(
	serverName string,
	upstreamReqs mcp.InputRequestMap,
	clientCaps *mcp.ClientCapabilities,
) (
	sanitized mcp.InputRequestMap,
	confirmReqs mcp.InputRequestMap,
	confirmKeys map[string]string,
	expectedKinds map[string]mrtrInputKind,
	err error,
) {
	sanitized = make(mcp.InputRequestMap, len(upstreamReqs))
	expectedKinds = make(map[string]mrtrInputKind, len(upstreamReqs))

	for _, id := range slices.Sorted(maps.Keys(upstreamReqs)) {
		req, kind, confirmReq, evalErr := b.evaluateSingleNativeInputRequest(serverName, upstreamReqs[id], clientCaps)
		if evalErr != nil {
			return nil, nil, nil, nil, evalErr
		}
		sanitized[id] = req
		expectedKinds[id] = kind
		if confirmReq != nil {
			if confirmReqs == nil {
				confirmReqs = make(mcp.InputRequestMap)
				confirmKeys = make(map[string]string)
			}
			ck := mrtrConfirmKeyPrefix + id
			confirmReqs[ck] = confirmReq
			confirmKeys[ck] = id
		}
	}
	return sanitized, confirmReqs, confirmKeys, expectedKinds, nil
}

func (b *mrtrBroker) evaluateSingleNativeInputRequest(
	serverName string,
	ir mcp.InputRequest,
	clientCaps *mcp.ClientCapabilities,
) (mcp.InputRequest, mrtrInputKind, *mcp.ElicitParams, error) {
	switch p := ir.(type) {
	//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
	case *mcp.ListRootsParams:
		if !clientHasRoots(clientCaps) {
			return nil, 0, nil, &jsonrpc.Error{
				Code:    jsonrpc.CodeMethodNotFound,
				Message: "client does not support roots",
			}
		}
		//nolint:staticcheck // SA1019: bridging MCP roots during SEP-2577 deprecation window
		return &mcp.ListRootsParams{}, mrtrInputRoots, nil, nil
	case *mcp.ElicitParams:
		clean, err := validateAndSanitizeElicitParams(serverName, p, clientCaps)
		if err != nil {
			return nil, 0, nil, err
		}
		return clean, mrtrInputElicit, nil, nil
	//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
	case *mcp.CreateMessageParams:
		cmParams := createMessageToWithTools(p)
		confirmReq, err := b.evaluateNativeSampling(serverName, cmParams, clientCaps)
		if err != nil {
			return nil, 0, nil, err
		}
		return cmParams, mrtrInputSampling, confirmReq, nil
	//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
	case *mcp.CreateMessageWithToolsParams:
		cmParams := cloneCreateMessageParams(p)
		confirmReq, err := b.evaluateNativeSampling(serverName, cmParams, clientCaps)
		if err != nil {
			return nil, 0, nil, err
		}
		return cmParams, mrtrInputSampling, confirmReq, nil
	default:
		return nil, 0, nil, invalidParamsError(fmt.Sprintf("unsupported upstream input request type %T", ir))
	}
}

//nolint:staticcheck // SA1019: bridging MCP sampling during SEP-2577 deprecation window
func (b *mrtrBroker) evaluateNativeSampling(
	serverName string,
	params *mcp.CreateMessageWithToolsParams,
	clientCaps *mcp.ClientCapabilities,
) (*mcp.ElicitParams, error) {
	if b == nil || b.bridge == nil || b.bridge.d == nil {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeInvalidRequest,
			Message: fmt.Sprintf("sampling from server %q denied: session bridge unavailable", serverName),
		}
	}
	dec, err := b.bridge.evaluateSamplingPolicy(serverName, params)
	if err != nil {
		return nil, err
	}
	if !supportsSamplingCaps(clientCaps) {
		return nil, &jsonrpc.Error{
			Code:    jsonrpc.CodeMethodNotFound,
			Message: "client does not support sampling",
		}
	}
	if params != nil && len(params.Tools) > 0 && !supportsSamplingToolsCaps(clientCaps) {
		return nil, invalidParamsError("client does not support tool-enabled sampling")
	}
	if dec.Action == guard.ActionAsk {
		if !supportsFormElicitationCaps(clientCaps) {
			return nil, &jsonrpc.Error{
				Code: jsonrpc.CodeInvalidRequest,
				Message: fmt.Sprintf(
					"sampling from server %q requires user confirmation via MCP form elicitation, which this client does not support",
					serverName,
				),
			}
		}
		return guard.BuildSamplingConfirmElicitParams(serverName, params), nil
	}
	return nil, nil
}

func (d *Daemon) mrtrBrokerAndOpts(
	callCtx context.Context,
	sessionID string,
	u *pool.Upstream,
	sink pool.ProgressSink,
	//nolint:staticcheck // SA1019: bridging SEP-2575 per-request log level
	metaLogLevel mcp.LoggingLevel,
) (*mrtrBroker, pool.CallOptions) {
	bridge := d.bridges.get(sessionID)
	var broker *mrtrBroker
	if bridge != nil {
		broker = bridge.mrtr
	}
	return broker, pool.CallOptions{
		Progress: sink,
		LogLevel: d.resolveCallLogLevel(callCtx, bridge, u, metaLogLevel),
	}
}

func (d *Daemon) execToolCallWithMRTR(
	callCtx context.Context,
	sessionID string,
	u *pool.Upstream,
	meta mrtrCallMeta,
	toolName string,
	rawArgs json.RawMessage,
	reqState string,
	inResp mcp.InputResponseMap,
	sink pool.ProgressSink,
	//nolint:staticcheck // SA1019: bridging SEP-2575 per-request log level
	metaLogLevel mcp.LoggingLevel,
	clientCaps *mcp.ClientCapabilities,
	before func() error,
) (*mcp.CallToolResult, bool, error) {
	return d.execToolCallWithMRTRConfirmed(
		callCtx, sessionID, u, meta, false, toolName, rawArgs, reqState, inResp, sink, metaLogLevel, clientCaps, before,
	)
}

func (d *Daemon) execToolCallWithMRTRConfirmed(
	callCtx context.Context,
	sessionID string,
	u *pool.Upstream,
	meta mrtrCallMeta,
	hubConfirmed bool,
	toolName string,
	rawArgs json.RawMessage,
	reqState string,
	inResp mcp.InputResponseMap,
	sink pool.ProgressSink,
	//nolint:staticcheck // SA1019: bridging SEP-2575 per-request log level
	metaLogLevel mcp.LoggingLevel,
	clientCaps *mcp.ClientCapabilities,
	before func() error, // runs once the call holds its slot
) (*mcp.CallToolResult, bool, error) {
	broker, baseOpts := d.mrtrBrokerAndOpts(callCtx, sessionID, u, sink, metaLogLevel)
	return execMRTR(
		callCtx, broker, u, meta, hubConfirmed, reqState, inResp, baseOpts, clientCaps,
		func(ctx context.Context, opts pool.CallOptions) (*mcp.CallToolResult, error) {
			opts.Before = before
			// A server of its own session is called on the suspended call's context.
			return u.CallToolWithOptions(pool.CopyTrace(ctx, callCtx), toolName, rawArgs, opts)
		},
		func(reqs mcp.InputRequestMap, state string) *mcp.CallToolResult {
			return &mcp.CallToolResult{InputRequests: reqs, RequestState: state}
		},
		func(res *mcp.CallToolResult) (mcp.InputRequestMap, string, bool) {
			if !callToolResultNeedsInput(res) {
				return nil, "", false
			}
			return res.InputRequests, res.RequestState, true
		},
	)
}

func (d *Daemon) execBridgeResourceRead(
	callCtx context.Context,
	sessionID string,
	u *pool.Upstream,
	meta mrtrCallMeta,
	rawURI string,
	reqState string,
	inResp mcp.InputResponseMap,
	sink pool.ProgressSink,
	//nolint:staticcheck // SA1019: bridging SEP-2575 per-request log level
	metaLogLevel mcp.LoggingLevel,
	clientCaps *mcp.ClientCapabilities,
) (*mcp.ReadResourceResult, bool, error) {
	broker, baseOpts := d.mrtrBrokerAndOpts(callCtx, sessionID, u, sink, metaLogLevel)
	return execMRTR(
		callCtx, broker, u, meta, false, reqState, inResp, baseOpts, clientCaps,
		func(ctx context.Context, opts pool.CallOptions) (*mcp.ReadResourceResult, error) {
			return u.ReadResourceWithOptions(ctx, rawURI, opts)
		},
		func(reqs mcp.InputRequestMap, state string) *mcp.ReadResourceResult {
			return &mcp.ReadResourceResult{InputRequests: reqs, RequestState: state}
		},
		func(res *mcp.ReadResourceResult) (mcp.InputRequestMap, string, bool) {
			if !readResourceResultNeedsInput(res) {
				return nil, "", false
			}
			return res.InputRequests, res.RequestState, true
		},
	)
}

func (d *Daemon) execBridgeGetPrompt(
	callCtx context.Context,
	sessionID string,
	u *pool.Upstream,
	meta mrtrCallMeta,
	promptName string,
	args map[string]string,
	reqState string,
	inResp mcp.InputResponseMap,
	sink pool.ProgressSink,
	//nolint:staticcheck // SA1019: bridging SEP-2575 per-request log level
	metaLogLevel mcp.LoggingLevel,
	clientCaps *mcp.ClientCapabilities,
) (*mcp.GetPromptResult, bool, error) {
	broker, baseOpts := d.mrtrBrokerAndOpts(callCtx, sessionID, u, sink, metaLogLevel)
	return execMRTR(
		callCtx, broker, u, meta, false, reqState, inResp, baseOpts, clientCaps,
		func(ctx context.Context, opts pool.CallOptions) (*mcp.GetPromptResult, error) {
			return u.GetPromptWithOptions(ctx, promptName, args, opts)
		},
		func(reqs mcp.InputRequestMap, state string) *mcp.GetPromptResult {
			return &mcp.GetPromptResult{InputRequests: reqs, RequestState: state}
		},
		func(res *mcp.GetPromptResult) (mcp.InputRequestMap, string, bool) {
			if !getPromptResultNeedsInput(res) {
				return nil, "", false
			}
			return res.InputRequests, res.RequestState, true
		},
	)
}
