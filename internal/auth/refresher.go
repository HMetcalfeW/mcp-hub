package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/hublog"
)

const (
	// lockWait outlasts the one token request a holder makes.
	lockWait    = 2 * defaultRefreshTimeout
	saveTimeout = 10 * time.Second
	// endDelay is how long an ended credential is left in the store. A writer
	// that takes no lock may be saving the token that replaced it.
	endDelay       = time.Second
	firstSaveRetry = time.Second
	maxSaveRetry   = time.Minute
	// refusedAge is how old an access token is before a refusal has it replaced,
	// so that a server that refuses every token costs one refresh a minute.
	refusedAge = time.Minute
)

// RefresherOptions configures a Refresher.
type RefresherOptions struct {
	Server     string // named in errors and log lines
	Endpoint   string
	Key        string          // the credential's name in Store
	Store      CredentialStore // nil keeps the credential in memory only
	HTTPClient *http.Client    // for token requests; redirects stay on their origin
	Logger     *slog.Logger    // nil discards
	// PersistAccessToken also stores the access token, so that a process that
	// waited for another one's refresh has nothing left to ask for.
	PersistAccessToken bool
}

// Refresher keeps one credential's access token fresh. A refresh token is spent
// once, whoever shares the Refresher or the store.
type Refresher struct {
	opts   RefresherOptions
	client *http.Client
	logger *slog.Logger
	state  *credentialState
}

// credentialState is what the Refreshers of one credential share in a process.
type credentialState struct {
	secretive
	turn    chan struct{} // held by the one goroutine using the fields below
	cred    Credential    // the newest there is
	stored  Credential    // what the store held when last read or written
	pending atomic.Bool   // cred is newer than the store
	dead    [2]string     // refresh tokens of the credential that was ended
	retry   *time.Timer
	pause   time.Duration
	unlock  func() // of the store's lock, while this process has it
}

func newCredentialState() *credentialState {
	return &credentialState{turn: make(chan struct{}, 1)}
}

// seed is what its owner offers the state once: a credential already read, or
// how to read one.
type seed struct {
	secretive
	read func() (Credential, error) // called in the turn; nil when cred is set
	cred Credential
	used bool // guarded by the state's turn
}

// NewRefresher builds a Refresher. It reads nothing from the store.
func NewRefresher(opts RefresherOptions) *Refresher {
	return newRefresher(opts, cloneRefreshHTTPClient(opts.HTTPClient), newCredentialState())
}

func newRefresher(opts RefresherOptions, client *http.Client, state *credentialState) *Refresher {
	return &Refresher{opts: opts, client: client, logger: hublog.Or(opts.Logger), state: state}
}

// Token returns the credential with a usable access token, refreshing it first
// when it has run out.
func (r *Refresher) Token(ctx context.Context) (Credential, error) {
	return r.token(ctx, nil, "")
}

// SavePending reports that the newest refresh token is not in the store yet.
func (r *Refresher) SavePending() bool { return r.state.pending.Load() }

// Flush waits for a refresh in flight and tries once more to store a credential
// that could not be saved. Call it before the process ends: an error means the
// credential would be lost.
func (r *Refresher) Flush(ctx context.Context) error {
	if err := r.acquire(ctx); err != nil {
		return fmt.Errorf("save OAuth token for server %q: a refresh is still in flight: %w", r.opts.Server, err)
	}
	defer r.release()
	if err := r.savePending(ctx); err != nil {
		return r.storeError("save", err)
	}
	if r.SavePending() {
		r.logger.Warn("refreshed OAuth token was never saved; sign in again after a restart",
			"func", "auth.Refresher.Flush",
			"server", r.opts.Server,
		)
		return fmt.Errorf("save OAuth token for server %q: not saved", r.opts.Server)
	}
	return nil
}

func (r *Refresher) acquire(ctx context.Context) error {
	select {
	case r.state.turn <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// release gives up the turn, and the store's lock unless a save is pending.
func (r *Refresher) release() {
	st := r.state
	if st.unlock != nil && !st.pending.Load() {
		st.unlock()
		st.unlock = nil
	}
	<-st.turn
}

// lock takes the store's lock, unless it is still held for a pending save. It is
// held until the newest refresh token is stored, so that no other process spends
// the one in the store. The caller holds the turn; release lets go.
func (r *Refresher) lock(ctx context.Context) error {
	if r.state.unlock != nil {
		return nil
	}
	unlock, err := r.opts.Store.Lock(ctx, r.opts.Key)
	if err != nil {
		return err
	}
	r.state.unlock = unlock
	return nil
}

// token is Token, taking what its owner offers the state first. refused is an
// access token that a server would not take, or "".
func (r *Refresher) token(ctx context.Context, offered *seed, refused string) (Credential, error) {
	if err := r.acquire(ctx); err != nil {
		return Credential{}, err
	}
	defer r.release()

	st := r.state
	if offered != nil && !offered.used {
		if offered.read != nil {
			var err error
			if offered.cred, err = offered.read(); err != nil {
				return Credential{}, err
			}
		}
		offered.used = true
		r.offer(ctx, offered.cred)
	}
	if !r.due(refused) {
		return st.cred.clone(), nil
	}
	if err := r.refresh(ctx, refused); err != nil {
		return Credential{}, err
	}
	return st.cred.clone(), nil
}

// due says that the refresh token is to be spent: the access token has run out,
// or it is the one refused, not a new one, and can be refreshed. The date of a credential is kept in
// the store, so its age holds for every process. One dated later than now is
// left alone. The caller holds the turn.
func (r *Refresher) due(refused string) bool {
	c := r.state.cred
	if refused == "" {
		return !c.oauth2Token().Valid()
	}
	return c.AccessToken == refused && c.RefreshToken != "" && time.Since(c.Saved) >= refusedAge
}

// offer takes a record that its reader has just seen. One dated before the last
// write was either read before that write, or written after the clock went back,
// and only the store can say which.
func (r *Refresher) offer(ctx context.Context, read Credential) {
	if read.Saved.Before(r.state.stored.Saved) && r.opts.Store != nil {
		ctx, cancel := context.WithTimeout(ctx, lockWait)
		defer cancel()
		current, err := r.opts.Store.Load(ctx, r.opts.Key)
		if err != nil {
			return // the next refresh reads it, or reports why it cannot
		}
		read = current
	}
	r.adopt(read)
}

// adopt takes what another writer put in the store. While a save is pending, the
// store holding what it held before is not news.
func (r *Refresher) adopt(stored Credential) {
	st := r.state
	if st.pending.Load() && sameTokens(stored, st.stored) {
		return
	}
	st.cred, st.stored = stored.clone(), stored.clone()
	st.pending.Store(false)
	r.stopRetry()
}

// forget drops the tokens in memory, so that they are not sent again.
func (r *Refresher) forget() {
	st := r.state
	st.cred.RefreshToken, st.cred.AccessToken = "", ""
	st.pending.Store(false)
	r.stopRetry()
}

// refresh leaves a usable access token in the state, from the store when another
// process got there first.
func (r *Refresher) refresh(ctx context.Context, refused string) error {
	st := r.state
	if r.opts.Store != nil {
		lockCtx, cancel := context.WithTimeout(ctx, lockWait)
		defer cancel()
		if err := r.lock(lockCtx); err != nil {
			// Refreshing without it could spend a token that another process is
			// spending, so this is "try again" and not "sign in".
			op := "lock"
			if errors.Is(err, context.DeadlineExceeded) {
				op = "another process is still refreshing or saving, try again: lock"
			}
			return r.storeError(op, err, ErrUnavailable)
		}

		if st.pending.Load() {
			if !r.save(ctx).IsZero() && st.cred.oauth2Token().Valid() {
				return nil
			}
		}
		stored, err := r.opts.Store.Load(lockCtx, r.opts.Key)
		switch {
		case errors.Is(err, ErrTokenNotFound):
			r.forget()
			return r.authRequired("no stored OAuth token")
		case err == nil:
			r.adopt(stored)
		case !st.pending.Load():
			// Another process may have spent the token in memory.
			return r.storeError("load", err)
		}
		if !r.due(refused) {
			return nil
		}
	}

	switch {
	case st.cred.RefreshToken != "" && slices.Contains(st.dead[:], st.cred.RefreshToken):
		return r.authRequired("token refresh failed (invalid_grant)")
	case st.cred.RefreshToken == "":
		return r.authRequired("access token expired without refresh token")
	case st.cred.TokenURL == "":
		return r.authRequired("access token expired and token endpoint is unavailable")
	}

	next, err := requestRefresh(ctx, r.client, st.cred)
	if err != nil {
		return r.refreshFailed(ctx, refused, err)
	}
	st.cred = next
	st.cred.Saved = time.Now().UTC() // its age counts from here, saved or not
	if refused != "" {
		r.logger.Info("the server refused the access token; it has been refreshed",
			"func", "auth.Refresher.refresh",
			"server", r.opts.Server,
		)
	}
	if r.opts.Store == nil {
		return nil
	}
	st.pending.Store(true)
	r.save(ctx)
	return nil
}

// refreshFailed returns nil when the access token in hand still serves.
func (r *Refresher) refreshFailed(ctx context.Context, refused string, err error) error {
	st := r.state
	failure := classifyRefresh(err, st.cred)
	if refused != "" && failure.kind != refreshUnavailable {
		// The caller is told of the server's refusal, not of this one.
		r.logger.Warn("the server refused the access token, and it could not be refreshed",
			"func", "auth.Refresher.refreshFailed",
			"server", r.opts.Server,
			"reason", failure.reason,
		)
	}
	switch failure.kind {
	case refreshEnded:
		r.end(ctx)
		return r.authRequired(failure.reason)
	case refreshRejected:
		return r.authRequired(failure.reason)
	default:
		// A refused token does not serve, whatever its expiry says.
		if st.cred.AccessToken != refused && time.Now().Before(st.cred.Expiry) {
			return nil
		}
		return &opaqueError{
			msg:   fmt.Sprintf("refresh token for server %q: %s", r.opts.Server, failure.reason),
			cause: errors.Join(ErrUnavailable, err),
		}
	}
}

// end deletes a credential that the authorization server has ended, unless
// another writer has replaced it. The caller holds the store's lock.
func (r *Refresher) end(ctx context.Context) {
	st := r.state
	// Should the delete fail, neither is sent again.
	st.dead = [2]string{st.cred.RefreshToken, st.stored.RefreshToken}
	defer r.forget()
	if r.opts.Store == nil {
		return
	}
	time.Sleep(endDelay)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancel()

	var err error
	if d, ok := r.opts.Store.(conditionalDeleter); ok {
		err = d.deleteIfUnchanged(ctx, r.opts.Key, st.stored)
	} else {
		var stored Credential
		if stored, err = r.opts.Store.Load(ctx, r.opts.Key); err == nil && sameTokens(stored, st.stored) {
			err = r.opts.Store.Delete(ctx, r.opts.Key)
		}
	}
	if err != nil && !errors.Is(err, ErrTokenNotFound) {
		r.logger.Warn("failed to delete ended OAuth token",
			"func", "auth.Refresher.end",
			"server", r.opts.Server,
			"err", r.scrub(err),
		)
	}
}

// save writes the pending credential, unless another writer has changed the
// store, and returns when it did. The caller holds the store's lock.
func (r *Refresher) save(ctx context.Context) time.Time {
	st := r.state
	next := st.cred.clone()
	next.Saved = time.Now().UTC()
	if !next.Saved.After(st.stored.Saved) {
		next.Saved = st.stored.Saved.Add(time.Nanosecond)
	}
	if !r.opts.PersistAccessToken {
		next.AccessToken, next.Expiry = "", time.Time{}
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancel()
	written, err := r.saveIfUnchanged(ctx, next)
	switch {
	case err != nil:
		level := slog.LevelDebug
		if st.pause == 0 {
			level = slog.LevelWarn
		}
		r.logger.Log(ctx, level, "failed to persist refreshed OAuth token",
			"func", "auth.Refresher.save",
			"server", r.opts.Server,
			"err", r.scrub(err),
		)
		r.scheduleRetry()
		return time.Time{}
	case !written:
		r.logger.Info("skipped persisting refreshed OAuth token because stored record changed concurrently",
			"func", "auth.Refresher.save",
			"server", r.opts.Server,
		)
		st.pending.Store(false)
		r.stopRetry()
		return time.Time{}
	}
	st.stored, st.cred.Saved = next, next.Saved
	st.pending.Store(false)
	r.stopRetry()
	return next.Saved
}

func (r *Refresher) saveIfUnchanged(ctx context.Context, next Credential) (bool, error) {
	if s, ok := r.opts.Store.(conditionalSaver); ok {
		return s.saveIfUnchanged(ctx, r.opts.Key, next, r.state.stored)
	}
	stored, err := r.opts.Store.Load(ctx, r.opts.Key)
	switch {
	case errors.Is(err, ErrTokenNotFound):
		return false, nil
	case err != nil:
		return false, err
	case !sameTokens(stored, r.state.stored):
		return false, nil
	}
	return true, r.opts.Store.Save(ctx, r.opts.Key, next)
}

// savePending saves under the store's lock. The caller holds the turn.
func (r *Refresher) savePending(ctx context.Context) error {
	if !r.SavePending() {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, saveTimeout)
	defer cancel()
	if err := r.lock(ctx); err != nil {
		return err
	}
	r.save(ctx)
	return nil
}

func (r *Refresher) scheduleRetry() {
	st := r.state
	pause := min(max(2*st.pause, firstSaveRetry), maxSaveRetry)
	r.stopRetry()
	st.pause = pause
	st.retry = time.AfterFunc(pause, r.retrySave)
}

func (r *Refresher) stopRetry() {
	st := r.state
	if st.retry != nil {
		st.retry.Stop()
		st.retry = nil
	}
	st.pause = 0
}

func (r *Refresher) retrySave() {
	ctx, cancel := context.WithTimeout(context.Background(), saveTimeout)
	defer cancel()
	if r.acquire(ctx) != nil {
		return
	}
	defer r.release()
	if err := r.savePending(ctx); err != nil {
		r.scheduleRetry()
	}
}

func (r *Refresher) authRequired(reason string) error {
	return NewAuthRequiredError(r.opts.Server, r.opts.Endpoint, loginHint(r.opts.Server), reason)
}

func (r *Refresher) scrub(err error) string {
	return scrubSecrets(err.Error(), r.state.cred, r.state.stored)
}

// storeError says what err says. errors.Is also matches the errors in as.
func (r *Refresher) storeError(op string, err error, as ...error) error {
	return &opaqueError{
		msg:   fmt.Sprintf("%s OAuth token for server %q: %s", op, r.opts.Server, r.scrub(err)),
		cause: errors.Join(append(as, err)...),
	}
}
