package daemon

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	upstreamUnsubscribeTimeout = 5 * time.Second
	upstreamRefreshTimeout     = 10 * time.Second
	upstreamResubscribeTimeout = 10 * time.Second
	// defaultResubscribeWait is how long after its restart callers of a stdio
	// server are held for its subscriptions. Restoring goes on after it.
	defaultResubscribeWait     = time.Second
	maxConcurrentNotifications = 32

	// Sentinel keys used exclusively to trigger go-sdk's internal debounced
	// list_changed broadcast across both 2025-11-25 and 2026-07-28 sessions.
	// protocolBridgeMiddleware intercepts all list/read/get calls so these
	// sentinels are never exposed to downstream clients.
	listChangedTriggerResourceURI = "mcp-hub://internal/list-changed-trigger"
	listChangedTriggerPromptName  = "__mcp_hub_list_changed_trigger__"
)

type upstreamSubKey struct {
	poolKey        string
	ownerSessionID string // "" for ScopeShared; owning downstream sessionID for ScopeSession
	rawURI         string
}

type upstreamInstanceKey struct {
	poolKey        string
	ownerSessionID string
}

type liveUpstreamRef struct {
	upstream   *pool.Upstream
	serverName string
	repoPath   string
	srvCfg     config.ServerConfig
	// resubscribed closes when the subscriptions held before this instance have
	// been sent to it. It is nil when there were none.
	resubscribed <-chan struct{}
}

type upstreamSubEntry struct {
	upstream   *pool.Upstream
	serverName string
	sessions   map[string]int // downstream sessionID -> refcount (>= 1)
	subscribed bool
	inFlight   chan struct{}
}

type pendingUnsubscribe struct {
	key      upstreamSubKey
	entry    *upstreamSubEntry
	upstream *pool.Upstream
	done     chan struct{}
}

type mcpSessionHandle struct {
	sessionID          string
	mode               string
	profile            string
	cwd                string
	mcpServer          *mcp.Server
	passthroughHandles map[string]*passthroughServerHandle

	// subs is protected by subscriptionHub.mu.
	subs map[upstreamSubKey]int
}

type sessionNotifyTarget struct {
	sessionID  string
	mode       string
	profile    string
	cwd        string
	mcpServer  *mcp.Server
	hasHandle  bool
	serverName string
}

type subscriptionHub struct {
	resubscribeWait time.Duration // defaultResubscribeWait when zero
	d               *Daemon

	mu            sync.Mutex
	closed        bool
	sessions      map[string]*mcpSessionHandle
	upstreamSubs  map[upstreamSubKey]*upstreamSubEntry
	liveUpstreams map[upstreamInstanceKey]liveUpstreamRef

	notifySem chan struct{}
	bgWG      sync.WaitGroup
}

func newSubscriptionHub(d *Daemon) *subscriptionHub {
	return &subscriptionHub{
		d:             d,
		sessions:      make(map[string]*mcpSessionHandle),
		upstreamSubs:  make(map[upstreamSubKey]*upstreamSubEntry),
		liveUpstreams: make(map[upstreamInstanceKey]liveUpstreamRef),
		notifySem:     make(chan struct{}, maxConcurrentNotifications),
	}
}

func upstreamSupportsResourceSubscribe(u *pool.Upstream) bool {
	if u == nil {
		return false
	}
	caps := u.ServerCapabilities()
	return caps != nil && caps.Resources != nil && caps.Resources.Subscribe
}

func newMCPSessionHandle(
	sessionID, mode string,
	params passthroughParams,
	upstreams []*passthroughServerHandle,
) *mcpSessionHandle {
	var handles map[string]*passthroughServerHandle
	if len(upstreams) > 0 {
		handles = make(map[string]*passthroughServerHandle, len(upstreams))
		for _, h := range upstreams {
			if h != nil && h.serverName != "" {
				handles[h.serverName] = h
			}
		}
	}
	return &mcpSessionHandle{
		sessionID:          sessionID,
		mode:               mode,
		profile:            params.profile,
		cwd:                params.cwd,
		passthroughHandles: handles,
		subs:               make(map[upstreamSubKey]int),
	}
}

func (h *subscriptionHub) registerSessionHandle(sess *mcpSessionHandle) {
	if h == nil || sess == nil || sess.sessionID == "" {
		return
	}
	h.mu.Lock()
	if !h.closed {
		h.sessions[sess.sessionID] = sess
	}
	h.mu.Unlock()
}

func (h *subscriptionHub) unregisterSession(sessionID string) {
	if h == nil || sessionID == "" {
		return
	}

	var toUnsub []pendingUnsubscribe
	h.mu.Lock()
	sess := h.sessions[sessionID]
	delete(h.sessions, sessionID)

	if sess != nil {
		for key := range sess.subs {
			if pending, ok := h.removeSessionFromEntryLocked(sessionID, key, true); ok {
				toUnsub = append(toUnsub, pending)
			}
		}
		clear(sess.subs)
	}
	for instKey := range h.liveUpstreams {
		if instKey.ownerSessionID == sessionID {
			delete(h.liveUpstreams, instKey)
		}
	}
	h.mu.Unlock()

	h.executePendingUnsubscribes(toUnsub)
}

func cloneServerConfigProfiles(srvCfg config.ServerConfig) config.ServerConfig {
	srvCfg.Profiles = slices.Clone(srvCfg.Profiles)
	return srvCfg
}

// awaitResubscribe holds a caller of a restarted stdio server until restored
// closes or ctx ends, and reports whether restored closed.
// Its next request would otherwise overtake the subscriptions on the same pipe.
func (h *subscriptionHub) awaitResubscribe(ctx context.Context, transport string, restored <-chan struct{}) bool {
	if restored == nil || transport != pool.TransportStdio {
		return false
	}
	select {
	case <-restored:
		return true
	case <-ctx.Done():
		return false
	}
}

// recordLiveUpstream notes that u serves poolKey. When u replaces an instance
// that held subscriptions, they are sent to u again, and the returned channel
// closes once that is done or resubscribeWait has passed since the restart.
// It is nil when there is nothing to wait for.
func (h *subscriptionHub) recordLiveUpstream(
	poolKey, ownerSessionID, serverName, repoPath string,
	srvCfg config.ServerConfig,
	u *pool.Upstream,
) <-chan struct{} {
	if h == nil || poolKey == "" || u == nil {
		return nil
	}
	key := upstreamInstanceKey{poolKey: poolKey, ownerSessionID: ownerSessionID}
	var (
		toResub      []upstreamSubKey
		resubscribed <-chan struct{}
		done         chan struct{}
	)

	h.mu.Lock()
	if !h.closed {
		prev, existed := h.liveUpstreams[key]
		if existed && prev.upstream == u {
			resubscribed = prev.resubscribed
		}
		// Only trigger resubscription when tracking a new or replaced upstream instance
		// so repeated acquires of the same pointer cannot cause retry storms.
		if (!existed || prev.upstream != u) && u.Healthy() && upstreamSupportsResourceSubscribe(u) {
			toResub = h.collectResubscribeKeysLocked(poolKey, ownerSessionID, u)
			if len(toResub) > 0 {
				h.bgWG.Add(1)
				done = make(chan struct{})
				resubscribed = done
			}
		}
		h.liveUpstreams[key] = liveUpstreamRef{
			upstream:     u,
			serverName:   serverName,
			repoPath:     repoPath,
			srvCfg:       cloneServerConfigProfiles(srvCfg),
			resubscribed: resubscribed,
		}
	}
	h.mu.Unlock()

	if len(toResub) > 0 {
		release := sync.OnceFunc(func() { close(done) })
		// One wait for all callers: a server that hangs must not hold each in turn.
		timer := time.AfterFunc(cmp.Or(h.resubscribeWait, defaultResubscribeWait), release)
		go func() {
			defer h.bgWG.Done()
			defer release()
			defer timer.Stop()
			h.resubscribeKeys(toResub, u)
		}()
	}
	return resubscribed
}

func (h *subscriptionHub) collectResubscribeKeysLocked(
	poolKey, ownerSessionID string,
	u *pool.Upstream,
) []upstreamSubKey {
	var keys []upstreamSubKey
	for subKey, entry := range h.upstreamSubs {
		if subKey.poolKey != poolKey || subKey.ownerSessionID != ownerSessionID {
			continue
		}
		if len(entry.sessions) == 0 {
			continue
		}
		if entry.upstream == u && entry.subscribed {
			continue
		}
		keys = append(keys, subKey)
	}
	return keys
}

func (h *subscriptionHub) resubscribeKeys(keys []upstreamSubKey, u *pool.Upstream) {
	ctx, cancel := context.WithTimeout(h.d.sessionCtx, upstreamResubscribeTimeout)
	defer cancel()

	for _, key := range keys {
		if ctx.Err() != nil || !u.Healthy() {
			return
		}
		h.resubscribeOne(ctx, key, u)
	}
}

func (h *subscriptionHub) resubscribeOne(ctx context.Context, key upstreamSubKey, u *pool.Upstream) {
	for {
		action, waitCh, entry := h.beginResubscribeLocked(key, u)
		switch action {
		case subscribeDone:
			return
		case subscribeWait:
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return
			}
		case subscribeCallUpstream:
			subErr := u.Subscribe(ctx, key.rawURI)
			h.finishResubscribe(key, entry, u, subErr)
			return
		}
	}
}

func (h *subscriptionHub) beginResubscribeLocked(
	key upstreamSubKey,
	u *pool.Upstream,
) (subscribeAction, <-chan struct{}, *upstreamSubEntry) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed || !u.Healthy() {
		return subscribeDone, nil, nil
	}
	instKey := upstreamInstanceKey{poolKey: key.poolKey, ownerSessionID: key.ownerSessionID}
	if ref, ok := h.liveUpstreams[instKey]; !ok || ref.upstream != u {
		return subscribeDone, nil, nil
	}
	entry := h.upstreamSubs[key]
	if entry == nil || len(entry.sessions) == 0 {
		return subscribeDone, nil, nil
	}
	if entry.inFlight != nil {
		return subscribeWait, entry.inFlight, nil
	}
	if entry.subscribed && entry.upstream == u {
		return subscribeDone, nil, nil
	}
	entry.inFlight = make(chan struct{})
	return subscribeCallUpstream, nil, entry
}

func (h *subscriptionHub) finishResubscribe(
	key upstreamSubKey,
	entry *upstreamSubEntry,
	u *pool.Upstream,
	subErr error,
) {
	h.mu.Lock()
	done := entry.inFlight
	stillCurrent := !h.closed && h.upstreamSubs[key] == entry
	instKey := upstreamInstanceKey{poolKey: key.poolKey, ownerSessionID: key.ownerSessionID}
	ref, liveOK := h.liveUpstreams[instKey]
	sameLive := liveOK && ref.upstream == u

	if subErr != nil {
		h.releaseEntryInFlightLocked(key, entry, done)
		h.mu.Unlock()
		if !errors.Is(subErr, pool.ErrUpstreamClosed) && h.d.sessionCtx.Err() == nil {
			h.d.logger.Warn("failed to re-subscribe upstream resource after reconnect",
				"func", "daemon.subscriptionHub.finishResubscribe",
				"server", logicalServerName(key.poolKey),
				"uri", key.rawURI,
				"error", subErr,
			)
		}
		return
	}

	if stillCurrent && sameLive && len(entry.sessions) > 0 {
		entry.upstream = u
		entry.subscribed = true
		h.releaseEntryInFlightLocked(key, entry, done)
		h.mu.Unlock()
		return
	}

	// Skip wire unsubscribe during shutdown because daemon pool teardown closes all upstreams.
	if h.closed {
		h.releaseEntryInFlightLocked(key, entry, done)
		h.mu.Unlock()
		return
	}
	h.mu.Unlock()

	h.unsubscribeOrphan(u, key)
	h.finishEntryInFlight(key, entry, done)
}

func (h *subscriptionHub) liveUpstream(poolKey, sessionID string, wantSpec pool.UpstreamSpec) *pool.Upstream {
	if h == nil || poolKey == "" {
		return nil
	}
	wantNorm := wantSpec.Normalized()
	owner := ""
	if wantNorm.Scope == pool.ScopeSession {
		owner = sessionID
	}
	key := upstreamInstanceKey{poolKey: poolKey, ownerSessionID: owner}

	h.mu.Lock()
	ref, ok := h.liveUpstreams[key]
	if ok && (ref.upstream == nil || !ref.upstream.Healthy()) {
		delete(h.liveUpstreams, key)
		ok = false
	}
	h.mu.Unlock()
	if !ok || !ref.upstream.SpecEqual(wantNorm) {
		return nil
	}
	return ref.upstream
}

func (h *subscriptionHub) liveUpstreamByOwner(poolKey, ownerSessionID string) (liveUpstreamRef, bool) {
	if h == nil || poolKey == "" {
		return liveUpstreamRef{}, false
	}
	key := upstreamInstanceKey{poolKey: poolKey, ownerSessionID: ownerSessionID}
	h.mu.Lock()
	ref, ok := h.liveUpstreams[key]
	if ok && (ref.upstream == nil || !ref.upstream.Healthy()) {
		delete(h.liveUpstreams, key)
		ok = false
	}
	h.mu.Unlock()
	return ref, ok
}

func (h *subscriptionHub) removeLiveUpstreamIfSame(poolKey, ownerSessionID string, u *pool.Upstream) {
	if h == nil || poolKey == "" || u == nil {
		return
	}
	key := upstreamInstanceKey{poolKey: poolKey, ownerSessionID: ownerSessionID}
	h.mu.Lock()
	if ref, ok := h.liveUpstreams[key]; ok && ref.upstream == u {
		delete(h.liveUpstreams, key)
	}
	h.mu.Unlock()
}

func (h *subscriptionHub) removeLiveUpstreamForSession(sessionID, poolKey string) {
	if h == nil || sessionID == "" || poolKey == "" {
		return
	}
	key := upstreamInstanceKey{poolKey: poolKey, ownerSessionID: sessionID}
	h.mu.Lock()
	delete(h.liveUpstreams, key)
	h.mu.Unlock()
}

func (h *subscriptionHub) updateLiveUpstreamConfig(poolKey string, srvCfg config.ServerConfig) {
	if h == nil || poolKey == "" {
		return
	}
	h.mu.Lock()
	for instKey, ref := range h.liveUpstreams {
		if instKey.poolKey != poolKey {
			continue
		}
		ref.srvCfg = cloneServerConfigProfiles(srvCfg)
		h.liveUpstreams[instKey] = ref
	}
	h.mu.Unlock()
}

func (h *subscriptionHub) subscribe(
	ctx context.Context,
	sessionID, poolKey, ownerSessionID, serverName, rawURI string,
	u *pool.Upstream,
	legacy bool,
) error {
	if h == nil {
		return errors.New("subscription hub unavailable")
	}
	key := upstreamSubKey{poolKey: poolKey, ownerSessionID: ownerSessionID, rawURI: rawURI}

	for {
		action, waitCh, entry, err := h.beginSubscribeLocked(sessionID, serverName, key, u, legacy)
		if err != nil {
			return err
		}
		if action == subscribeDone {
			return nil
		}
		if action == subscribeWait {
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		subErr := u.Subscribe(ctx, rawURI)
		return h.finishSubscribe(sessionID, serverName, key, entry, u, legacy, subErr)
	}
}

type subscribeAction int

const (
	subscribeDone subscribeAction = iota
	subscribeWait
	subscribeCallUpstream
)

func (h *subscriptionHub) beginSubscribeLocked(
	sessionID, serverName string,
	key upstreamSubKey,
	u *pool.Upstream,
	legacy bool,
) (subscribeAction, <-chan struct{}, *upstreamSubEntry, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return subscribeDone, nil, nil, errors.New("daemon is shutting down")
	}
	sess := h.sessions[sessionID]
	if sess == nil {
		return subscribeDone, nil, nil, errors.New("session is closed")
	}

	entry := h.upstreamSubs[key]
	if entry != nil && entry.inFlight != nil {
		return subscribeWait, entry.inFlight, nil, nil
	}
	if entry != nil && entry.subscribed && entry.upstream == u && u.Healthy() {
		addSessionSubRefLocked(sess, entry, key, legacy)
		return subscribeDone, nil, nil, nil
	}

	if entry == nil {
		entry = &upstreamSubEntry{
			serverName: serverName,
			sessions:   make(map[string]int),
		}
		h.upstreamSubs[key] = entry
	}
	entry.inFlight = make(chan struct{})
	return subscribeCallUpstream, nil, entry, nil
}

func (h *subscriptionHub) finishSubscribe(
	sessionID, serverName string,
	key upstreamSubKey,
	entry *upstreamSubEntry,
	u *pool.Upstream,
	legacy bool,
	subErr error,
) error {
	h.mu.Lock()
	done := entry.inFlight
	stillCurrent := !h.closed && h.upstreamSubs[key] == entry

	if subErr != nil {
		h.releaseEntryInFlightLocked(key, entry, done)
		h.mu.Unlock()
		return subErr
	}

	if sess := h.sessions[sessionID]; stillCurrent && sess != nil {
		addSessionSubRefLocked(sess, entry, key, legacy)
		entry.upstream = u
		entry.serverName = serverName
		entry.subscribed = true
		h.releaseEntryInFlightLocked(key, entry, done)
		h.mu.Unlock()
		return nil
	}

	cancelErr := errors.New("subscription canceled due to session close or server reload")
	if stillCurrent && len(entry.sessions) > 0 {
		// Another subscriber remains attached on this entry; bind the new upstream cleanly.
		entry.upstream = u
		entry.serverName = serverName
		entry.subscribed = true
		h.releaseEntryInFlightLocked(key, entry, done)
		h.mu.Unlock()
		return cancelErr
	}

	// Keep entry.inFlight non-nil across the orphan wire unsubscribe so concurrent
	// subscribers wait until teardown completes on the wire before sending Subscribe.
	h.mu.Unlock()

	h.unsubscribeOrphan(u, key)
	h.finishEntryInFlight(key, entry, done)
	return cancelErr
}

func (h *subscriptionHub) releaseEntryInFlightLocked(key upstreamSubKey, entry *upstreamSubEntry, done chan struct{}) {
	if h.upstreamSubs[key] == entry && len(entry.sessions) == 0 {
		delete(h.upstreamSubs, key)
	}
	entry.inFlight = nil
	close(done)
}

func (h *subscriptionHub) finishEntryInFlight(key upstreamSubKey, entry *upstreamSubEntry, done chan struct{}) {
	h.mu.Lock()
	h.releaseEntryInFlightLocked(key, entry, done)
	h.mu.Unlock()
}

func addSessionSubRefLocked(sess *mcpSessionHandle, entry *upstreamSubEntry, key upstreamSubKey, legacy bool) {
	if legacy {
		entry.sessions[sess.sessionID] = 1
		sess.subs[key] = 1
		return
	}
	entry.sessions[sess.sessionID]++
	sess.subs[key]++
}

func (h *subscriptionHub) unsubscribe(sessionID, serverName, rawURI string, legacy bool) {
	if h == nil || sessionID == "" || serverName == "" || rawURI == "" {
		return
	}

	var toUnsub []pendingUnsubscribe
	h.mu.Lock()
	sess := h.sessions[sessionID]
	if sess != nil {
		for key := range sess.subs {
			if key.rawURI != rawURI || logicalServerName(key.poolKey) != serverName {
				continue
			}
			if pending, ok := h.removeSessionFromEntryLocked(sessionID, key, legacy); ok {
				toUnsub = append(toUnsub, pending)
			}
		}
	}
	h.mu.Unlock()

	h.executePendingUnsubscribes(toUnsub)
}

func (h *subscriptionHub) removeSessionFromEntryLocked(
	sessionID string,
	key upstreamSubKey,
	removeAll bool,
) (pendingUnsubscribe, bool) {
	if sess := h.sessions[sessionID]; sess != nil {
		if removeAll || sess.subs[key] <= 1 {
			delete(sess.subs, key)
		} else {
			sess.subs[key]--
		}
	}

	entry := h.upstreamSubs[key]
	if entry == nil {
		return pendingUnsubscribe{}, false
	}
	if removeAll || entry.sessions[sessionID] <= 1 {
		delete(entry.sessions, sessionID)
	} else {
		entry.sessions[sessionID]--
	}
	if len(entry.sessions) > 0 {
		return pendingUnsubscribe{}, false
	}
	if entry.inFlight != nil {
		// Delegate teardown to the active inFlight owner while keeping entry in the map
		// so concurrent callers serialize behind it.
		return pendingUnsubscribe{}, false
	}
	if !entry.subscribed || entry.upstream == nil {
		delete(h.upstreamSubs, key)
		return pendingUnsubscribe{}, false
	}

	done := make(chan struct{})
	u := entry.upstream
	entry.subscribed = false
	entry.upstream = nil
	entry.inFlight = done
	return pendingUnsubscribe{
		key:      key,
		entry:    entry,
		upstream: u,
		done:     done,
	}, true
}

func (h *subscriptionHub) unsubscribeParentContext() context.Context {
	// Derive from daemon sessionCtx (never the canceled listen ctx) so 2026-07-28
	// deferred unsubscribes succeed while daemon shutdown cancels immediately.
	if h.d != nil && h.d.sessionCtx != nil {
		return h.d.sessionCtx
	}
	return context.Background()
}

func (h *subscriptionHub) unsubscribeOrphan(u *pool.Upstream, key upstreamSubKey) {
	ctx, cancel := context.WithTimeout(h.unsubscribeParentContext(), upstreamUnsubscribeTimeout)
	defer cancel()
	h.callUpstreamUnsubscribe(ctx, u, key.poolKey, key.rawURI)
}

func (h *subscriptionHub) executePendingUnsubscribes(pending []pendingUnsubscribe) {
	if len(pending) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(h.unsubscribeParentContext(), upstreamUnsubscribeTimeout)
	defer cancel()

	for _, p := range pending {
		h.callUpstreamUnsubscribe(ctx, p.upstream, p.key.poolKey, p.key.rawURI)
		h.finishEntryInFlight(p.key, p.entry, p.done)
	}
}

func (h *subscriptionHub) callUpstreamUnsubscribe(ctx context.Context, u *pool.Upstream, poolKey, rawURI string) {
	if u == nil || !u.Healthy() || ctx.Err() != nil {
		return
	}
	if err := u.Unsubscribe(ctx, rawURI); err != nil && !errors.Is(err, pool.ErrUpstreamClosed) && ctx.Err() == nil {
		h.d.logger.Debug("failed to unsubscribe upstream resource",
			"func", "daemon.subscriptionHub.callUpstreamUnsubscribe",
			"server", logicalServerName(poolKey),
			"uri", rawURI,
			"error", err,
		)
	}
}

func (h *subscriptionHub) detachPoolKey(poolKey string) {
	if h == nil || poolKey == "" {
		return
	}
	h.detachMatching(func(key string) bool { return key == poolKey })
}

func (h *subscriptionHub) detachPoolKeyPrefix(prefix string) {
	if h == nil || prefix == "" {
		return
	}
	h.detachMatching(func(key string) bool { return strings.HasPrefix(key, prefix) })
}

func (h *subscriptionHub) detachMatching(match func(poolKey string) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for key, entry := range h.upstreamSubs {
		if !match(key.poolKey) {
			continue
		}
		for sid := range entry.sessions {
			if sess := h.sessions[sid]; sess != nil {
				delete(sess.subs, key)
			}
		}
		clear(entry.sessions)
		entry.subscribed = false
		entry.upstream = nil
		delete(h.upstreamSubs, key)
	}
	for instKey := range h.liveUpstreams {
		if match(instKey.poolKey) {
			delete(h.liveUpstreams, instKey)
		}
	}
}

func (h *subscriptionHub) reconcileConfigReload(oldCfg, newCfg *config.Config) {
	if h == nil || oldCfg == nil || newCfg == nil {
		return
	}
	for name, oldSrv := range oldCfg.Servers {
		newSrv, exists := newCfg.Servers[name]
		if !exists || !serverConfigToSpec(name, oldSrv).Equal(serverConfigToSpec(name, newSrv)) {
			h.detachPoolKey(name)
			continue
		}
		h.updateLiveUpstreamConfig(name, newSrv)
		if !slices.Equal(oldSrv.Profiles, newSrv.Profiles) {
			h.dropIneligibleProfileSubscriptions(name, newSrv)
		}
	}
}

func (h *subscriptionHub) dropIneligibleProfileSubscriptions(poolKey string, srvCfg config.ServerConfig) {
	var toUnsub []pendingUnsubscribe

	h.mu.Lock()
	for sid, sess := range h.sessions {
		if srvCfg.MatchesProfile(sess.profile) {
			continue
		}
		for key := range sess.subs {
			if key.poolKey != poolKey {
				continue
			}
			if pending, ok := h.removeSessionFromEntryLocked(sid, key, true); ok {
				toUnsub = append(toUnsub, pending)
			}
		}
	}
	h.mu.Unlock()

	h.executePendingUnsubscribes(toUnsub)
}

func (h *subscriptionHub) close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	for _, entry := range h.upstreamSubs {
		clear(entry.sessions)
		entry.subscribed = false
		entry.upstream = nil
	}
	for _, sess := range h.sessions {
		clear(sess.subs)
	}
	clear(h.sessions)
	clear(h.upstreamSubs)
	clear(h.liveUpstreams)
	h.mu.Unlock()

	h.bgWG.Wait()
}

func (d *Daemon) upstreamEventCallbacks(extra *pool.UpstreamEventCallbacks) *pool.UpstreamEventCallbacks {
	cb := &pool.UpstreamEventCallbacks{
		OnResourceUpdated: func(poolKey, sessionID, rawURI string) {
			d.subHub.onUpstreamResourceUpdated(poolKey, sessionID, rawURI)
			if extra != nil && extra.OnResourceUpdated != nil {
				extra.OnResourceUpdated(poolKey, sessionID, rawURI)
			}
		},
		OnResourceSubscriptionEnded: func(poolKey, sessionID, rawURI string) {
			d.subHub.onUpstreamResourceSubscriptionEnded(poolKey, sessionID, rawURI)
			if extra != nil && extra.OnResourceSubscriptionEnded != nil {
				extra.OnResourceSubscriptionEnded(poolKey, sessionID, rawURI)
			}
		},
		OnResourceListChanged: func(poolKey, sessionID string) {
			d.subHub.onUpstreamResourceListChanged(poolKey, sessionID)
			if extra != nil && extra.OnResourceListChanged != nil {
				extra.OnResourceListChanged(poolKey, sessionID)
			}
		},
		OnPromptListChanged: func(poolKey, sessionID string) {
			d.subHub.onUpstreamPromptListChanged(poolKey, sessionID)
			if extra != nil && extra.OnPromptListChanged != nil {
				extra.OnPromptListChanged(poolKey, sessionID)
			}
		},
		OnToolListChanged: func(poolKey, sessionID string) {
			d.subHub.onUpstreamToolListChanged(poolKey, sessionID)
			if extra != nil && extra.OnToolListChanged != nil {
				extra.OnToolListChanged(poolKey, sessionID)
			}
		},
	}
	return cb
}

// onUpstreamToolListChanged reads the announced list, for the catalog and for
// the passthrough sessions on that connection.
func (h *subscriptionHub) onUpstreamToolListChanged(poolKey, ownerSessionID string) {
	if h == nil || poolKey == "" || h.d.sessionCtx.Err() != nil {
		return
	}
	ref, ok := h.liveUpstreamByOwner(poolKey, ownerSessionID)
	if !ok || ref.upstream == nil {
		return
	}
	ctx, cancel := context.WithTimeout(h.d.sessionCtx, upstreamRefreshTimeout)
	defer cancel()
	before := ref.upstream.Tools()
	tools, err := ref.upstream.RefreshTools(ctx)
	if err != nil {
		h.d.logger.Debug("failed to refresh tools on list_changed notification",
			"func", "daemon.subscriptionHub.onUpstreamToolListChanged",
			"server", ref.serverName,
			"error", err,
		)
		return
	}
	h.commitRefSnapshotToCatalog(ref)
	h.d.offerListed(ref.upstream)
	h.d.warnNewlyUnmatched(ref, before, tools)
}

func (h *subscriptionHub) onUpstreamResourceSubscriptionEnded(poolKey, ownerSessionID, rawURI string) {
	if h == nil || poolKey == "" || rawURI == "" {
		return
	}
	key := upstreamSubKey{poolKey: poolKey, ownerSessionID: ownerSessionID, rawURI: rawURI}
	instKey := upstreamInstanceKey{poolKey: poolKey, ownerSessionID: ownerSessionID}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	entry := h.upstreamSubs[key]
	if entry == nil || entry.inFlight != nil {
		return
	}
	liveRef, hasLive := h.liveUpstreams[instKey]
	if entry.upstream == nil || !entry.upstream.Healthy() || !hasLive || entry.upstream == liveRef.upstream {
		// Keep entry.sessions intact so later unsubscribes clean up and a subsequent
		// subscribe or respawn re-establishes the upstream subscription instead of
		// short-circuiting on stale subscribed state.
		entry.subscribed = false
		entry.upstream = nil
	}
}

func (h *subscriptionHub) onUpstreamResourceUpdated(poolKey, ownerSessionID, rawURI string) {
	if h == nil || poolKey == "" || rawURI == "" || h.d.sessionCtx.Err() != nil {
		return
	}
	key := upstreamSubKey{poolKey: poolKey, ownerSessionID: ownerSessionID, rawURI: rawURI}
	targets := h.snapshotUpdateTargets(key)
	if len(targets) == 0 {
		return
	}

	for _, target := range targets {
		if !h.isSessionAuthorizedForPoolKey(target, poolKey, false) {
			h.dropSessionSubKey(target.sessionID, key)
			continue
		}
		hubURI, err := catalog.EncodeResourceURI(target.serverName, rawURI)
		if err != nil {
			continue
		}
		h.dispatchResourceUpdated(target, hubURI)
	}
}

func (h *subscriptionHub) tryStartBackground() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.bgWG.Add(1)
	return true
}

func (h *subscriptionHub) dispatchResourceUpdated(target sessionNotifyTarget, hubURI string) {
	select {
	case h.notifySem <- struct{}{}:
		if !h.tryStartBackground() {
			<-h.notifySem
			return
		}
		go func(srv *mcp.Server, uri string) {
			defer func() {
				<-h.notifySem
				h.bgWG.Done()
			}()
			// Server.ResourceUpdated uses go-sdk's internal notifyTimeout; pass sessionCtx
			// directly and run concurrently so one stalled client cannot stall siblings.
			_ = srv.ResourceUpdated(h.d.sessionCtx, &mcp.ResourceUpdatedNotificationParams{URI: uri})
		}(target.mcpServer, hubURI)
	default:
		h.d.logger.Warn("dropped resource update notification because notification worker pool is saturated",
			"func", "daemon.subscriptionHub.dispatchResourceUpdated",
			"session_id", target.sessionID,
			"server", target.serverName,
			"uri", hubURI,
		)
	}
}

func (h *subscriptionHub) snapshotUpdateTargets(key upstreamSubKey) []sessionNotifyTarget {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return nil
	}
	entry := h.upstreamSubs[key]
	if entry == nil || len(entry.sessions) == 0 {
		return nil
	}
	targets := make([]sessionNotifyTarget, 0, len(entry.sessions))
	for sid := range entry.sessions {
		sess := h.sessions[sid]
		if sess == nil || sess.mcpServer == nil {
			continue
		}
		targets = append(targets, sessionNotifyTarget{
			sessionID:  sess.sessionID,
			mode:       sess.mode,
			profile:    sess.profile,
			cwd:        sess.cwd,
			mcpServer:  sess.mcpServer,
			hasHandle:  sess.passthroughHandles[entry.serverName] != nil,
			serverName: entry.serverName,
		})
	}
	return targets
}

func (h *subscriptionHub) dropSessionSubKey(sessionID string, key upstreamSubKey) {
	h.mu.Lock()
	pending, ok := h.removeSessionFromEntryLocked(sessionID, key, true)
	h.mu.Unlock()
	if ok {
		h.executePendingUnsubscribes([]pendingUnsubscribe{pending})
	}
}

func (h *subscriptionHub) onUpstreamResourceListChanged(poolKey, ownerSessionID string) {
	if h == nil || poolKey == "" || h.d.sessionCtx.Err() != nil {
		return
	}
	ref, ok := h.liveUpstreamByOwner(poolKey, ownerSessionID)
	if ok {
		h.refreshUpstreamResourcesAndCatalog(ref, ownerSessionID)
	}
	serverName := logicalServerName(poolKey)
	if ok && ref.serverName != "" {
		serverName = ref.serverName
	}

	for _, target := range h.snapshotListChangedTargets(ownerSessionID, serverName) {
		if !h.isSessionAuthorizedForPoolKey(target, poolKey, true) {
			continue
		}
		// AddResource replaces a single sentinel URI to invoke go-sdk's internal
		// debounced notifications/resources/list_changed across 2025-11-25 and 2026-07-28.
		// protocolBridgeMiddleware intercepts all resources/* RPCs so the nil handler is unreachable.
		target.mcpServer.AddResource(&mcp.Resource{
			URI:  listChangedTriggerResourceURI,
			Name: "mcp-hub-list-changed-trigger",
		}, nil)
	}
}

func (h *subscriptionHub) onUpstreamPromptListChanged(poolKey, ownerSessionID string) {
	if h == nil || poolKey == "" || h.d.sessionCtx.Err() != nil {
		return
	}
	ref, ok := h.liveUpstreamByOwner(poolKey, ownerSessionID)
	if ok {
		h.refreshUpstreamPromptsAndCatalog(ref, ownerSessionID)
	}
	serverName := logicalServerName(poolKey)
	if ok && ref.serverName != "" {
		serverName = ref.serverName
	}

	for _, target := range h.snapshotListChangedTargets(ownerSessionID, serverName) {
		if !h.isSessionAuthorizedForPoolKey(target, poolKey, true) {
			continue
		}
		// AddPrompt replaces a single sentinel prompt to invoke go-sdk's internal
		// debounced notifications/prompts/list_changed across 2025-11-25 and 2026-07-28.
		// protocolBridgeMiddleware intercepts all prompts/* RPCs so the nil handler is unreachable.
		target.mcpServer.AddPrompt(&mcp.Prompt{
			Name: listChangedTriggerPromptName,
		}, nil)
	}
}

func (h *subscriptionHub) refreshUpstreamResourcesAndCatalog(ref liveUpstreamRef, ownerSessionID string) {
	ctx, cancel := context.WithTimeout(h.d.sessionCtx, upstreamRefreshTimeout)
	defer cancel()

	if _, err := ref.upstream.RefreshResources(ctx); err != nil && ctx.Err() == nil {
		h.d.logger.Debug("failed to refresh resources on list_changed notification",
			"func", "daemon.subscriptionHub.refreshUpstreamResourcesAndCatalog",
			"server", ref.serverName,
			"error", err,
		)
	}
	if _, err := ref.upstream.RefreshResourceTemplates(ctx); err != nil && ctx.Err() == nil {
		h.d.logger.Debug("failed to refresh resource templates on list_changed notification",
			"func", "daemon.subscriptionHub.refreshUpstreamResourcesAndCatalog",
			"server", ref.serverName,
			"error", err,
		)
	}
	if ownerSessionID == "" && ref.upstream.Scope() == pool.ScopeShared {
		h.commitRefSnapshotToCatalog(ref)
	}
}

func (h *subscriptionHub) refreshUpstreamPromptsAndCatalog(ref liveUpstreamRef, ownerSessionID string) {
	ctx, cancel := context.WithTimeout(h.d.sessionCtx, upstreamRefreshTimeout)
	defer cancel()

	if _, err := ref.upstream.RefreshPrompts(ctx); err != nil && ctx.Err() == nil {
		h.d.logger.Debug("failed to refresh prompts on list_changed notification",
			"func", "daemon.subscriptionHub.refreshUpstreamPromptsAndCatalog",
			"server", ref.serverName,
			"error", err,
		)
	}
	if ownerSessionID == "" && ref.upstream.Scope() == pool.ScopeShared {
		h.commitRefSnapshotToCatalog(ref)
	}
}

func (h *subscriptionHub) commitRefSnapshotToCatalog(ref liveUpstreamRef) {
	if ref.upstream == nil || !ref.upstream.Healthy() || ref.serverName == "" || ref.upstream.Scope() != pool.ScopeShared {
		return
	}
	var (
		view   effectiveView
		srvCfg config.ServerConfig
	)
	if ref.repoPath != "" {
		trustedRepo, ok := h.d.loadTrustedRepo(ref.repoPath)
		if !ok {
			return
		}
		activeSrv, active := h.d.activeTrustedRepoServer(trustedRepo, ref.serverName)
		if !active {
			return
		}
		poolKey := TokenStoreKey(ref.repoPath, ref.serverName)
		if !ref.upstream.SpecEqual(serverConfigToSpec(poolKey, activeSrv)) {
			return
		}
		srvCfg = activeSrv
		view = effectiveView{
			cfg:              &config.Config{Servers: map[string]config.ServerConfig{ref.serverName: srvCfg}},
			repoPath:         ref.repoPath,
			repoServers:      map[string]struct{}{ref.serverName: {}},
			untrustedServers: map[string]config.ServerConfig{},
		}
	} else {
		globalCfg := h.d.configSnapshot()
		if globalCfg == nil {
			return
		}
		activeSrv, ok := globalCfg.Servers[ref.serverName]
		if !ok || !ref.upstream.SpecEqual(serverConfigToSpec(ref.serverName, activeSrv)) {
			return
		}
		srvCfg = activeSrv
		view = globalOnlyView(globalCfg)
	}
	tools := ref.upstream.Tools()
	// The upstream's list must not pass for a new one while the entry is stale.
	if cat := h.d.catalogForView(view); cat != nil && cat.Servers[ref.serverName].ToolsStale {
		var err error
		if tools, err = ref.upstream.RefreshTools(h.d.sessionCtx); err != nil {
			return
		}
	}
	h.d.updateServerCatalogSnapshot(view, ref.serverName, srvCfg, ref.upstream, tools, false)
}

// passthroughSessions returns the open passthrough sessions. What is read of one
// here does not change after it is registered.
func (h *subscriptionHub) passthroughSessions() []*mcpSessionHandle {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []*mcpSessionHandle
	for _, sess := range h.sessions {
		if sess != nil && sess.mcpServer != nil && sess.mode == ModePassthrough {
			out = append(out, sess)
		}
	}
	return out
}

func (h *subscriptionHub) snapshotListChangedTargets(ownerSessionID, serverName string) []sessionNotifyTarget {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return nil
	}
	if ownerSessionID != "" {
		sess := h.sessions[ownerSessionID]
		if sess == nil || sess.mcpServer == nil {
			return nil
		}
		return []sessionNotifyTarget{{
			sessionID:  sess.sessionID,
			mode:       sess.mode,
			profile:    sess.profile,
			cwd:        sess.cwd,
			mcpServer:  sess.mcpServer,
			hasHandle:  sess.passthroughHandles[serverName] != nil,
			serverName: serverName,
		}}
	}

	targets := make([]sessionNotifyTarget, 0, len(h.sessions))
	for _, sess := range h.sessions {
		if sess == nil || sess.mcpServer == nil {
			continue
		}
		targets = append(targets, sessionNotifyTarget{
			sessionID:  sess.sessionID,
			mode:       sess.mode,
			profile:    sess.profile,
			cwd:        sess.cwd,
			mcpServer:  sess.mcpServer,
			hasHandle:  sess.passthroughHandles[serverName] != nil,
			serverName: serverName,
		})
	}
	return targets
}

func (h *subscriptionHub) isSessionAuthorizedForPoolKey(
	target sessionNotifyTarget,
	poolKey string,
	requirePassthroughHandle bool,
) bool {
	view := h.d.resolveEffectiveView(target.cwd)
	if view.isUntrustedServer(target.serverName) {
		return false
	}
	srvCfg, ok := view.cfg.Servers[target.serverName]
	if !ok || !srvCfg.MatchesProfile(target.profile) {
		return false
	}
	if poolServerKey(view, target.serverName) != poolKey {
		return false
	}
	if view.isRepoServer(target.serverName) && !h.d.isRepoServerCurrent(view.repoPath, view.repoHash, target.serverName, srvCfg) {
		return false
	}
	if requirePassthroughHandle && target.mode == ModePassthrough && !target.hasHandle {
		return false
	}
	return true
}
