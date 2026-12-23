package pool

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	methodProgress = "notifications/progress"

	progressQueueSize   = 32
	progressSendTimeout = 2 * time.Second
	progressDrainBudget = 100 * time.Millisecond
	progressCancelGrace = 50 * time.Millisecond
	// progressArrivalBudget bounds the wait for notifications already read off
	// the wire to reach their handler.
	progressArrivalBudget = time.Second
)

// ProgressUpdate represents an upstream MCP notifications/progress payload.
type ProgressUpdate struct {
	Progress float64
	Total    float64
	Message  string
}

// ProgressSink receives forwarded upstream progress updates for a single tool call.
type ProgressSink func(ctx context.Context, update ProgressUpdate)

type progressSub struct {
	ctx    context.Context
	cancel context.CancelFunc
	ch     chan ProgressUpdate
	done   chan struct{}

	read     atomic.Uint64 // notifications read off the wire
	handled  atomic.Uint64 // notifications handleNotification is finished with
	advanced chan struct{} // signals that handled grew
}

type progressTracker struct {
	server string
	logger *slog.Logger

	seq  atomic.Uint64
	mu   sync.RWMutex
	subs map[string]*progressSub
	live map[*progressSub]struct{} // forwarders that have not returned
	hook panicHook
}

func newProgressTracker(server string, logger *slog.Logger) *progressTracker {
	return &progressTracker{
		server: server,
		logger: logger,
		subs:   make(map[string]*progressSub),
		live:   make(map[*progressSub]struct{}),
	}
}

func (t *progressTracker) register(ctx context.Context, sink ProgressSink) (string, func()) {
	// Always mint a string token because go-sdk's CallToolParams.SetProgressToken
	// rejects float64 and panics on unsupported numeric types.
	token := "hub-prog-" + strconv.FormatUint(t.seq.Add(1), 10)
	subCtx, subCancel := context.WithCancel(ctx)
	sub := &progressSub{
		ctx:      subCtx,
		cancel:   subCancel,
		ch:       make(chan ProgressUpdate, progressQueueSize),
		done:     make(chan struct{}),
		advanced: make(chan struct{}, 1),
	}

	t.mu.Lock()
	t.subs[token] = sub
	t.live[sub] = struct{}{}
	t.mu.Unlock()

	goSafe(t.logger, t.server, "progress callback", t.hook.fire, func() { t.forward(sub, sink) })

	var once sync.Once
	return token, func() {
		once.Do(func() {
			t.unregister(token)
		})
	}
}

// tap reports every progress notification the connection reads, at the time it is
// read. go-sdk gives a response to its caller right then, while notifications read
// before it may still be queued for their handler. LoggingTransport is used because
// it forwards the unexported methods of the connection it wraps.
func (t *progressTracker) tap(transport mcp.Transport) mcp.Transport {
	return &mcp.LoggingTransport{Transport: transport, Writer: progressReadTap{t}}
}

type progressReadTap struct{ t *progressTracker }

// Write receives one "read: <message>" or "write: <message>" line per message.
func (p progressReadTap) Write(line []byte) (int, error) {
	data, ok := bytes.CutPrefix(line, []byte("read: "))
	if ok && bytes.Contains(data, []byte(methodProgress)) {
		p.t.noteRead(data)
	}
	return len(line), nil
}

// noteRead counts data if handleNotification will be called for it.
func (t *progressTracker) noteRead(data []byte) {
	msg, err := jsonrpc.DecodeMessage(bytes.TrimSpace(data))
	req, ok := msg.(*jsonrpc.Request)
	if err != nil || !ok || req.IsCall() || req.Method != methodProgress {
		return
	}
	params, ok := decodeProgressParams(req.Params)
	if !ok {
		return
	}
	if sub := t.lookup(params.ProgressToken); sub != nil {
		sub.read.Add(1)
	}
}

// decodeProgressParams matches keys by exact case, as go-sdk does. encoding/json
// alone would count a "ProgressToken" that the handler never sees.
func decodeProgressParams(raw []byte) (params mcp.ProgressNotificationParams, ok bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return params, false
	}
	maps.DeleteFunc(fields, func(key string, _ json.RawMessage) bool {
		switch key {
		case "_meta", "progressToken", "progress", "total", "message":
			return false
		}
		return true
	})
	exact, err := json.Marshal(fields)
	return params, err == nil && json.Unmarshal(exact, &params) == nil
}

func (t *progressTracker) lookup(token any) *progressSub {
	name, ok := token.(string)
	if !ok {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.subs[name]
}

// awaitRead returns once every notification read so far has been handled. Those
// read later follow the response and may be dropped.
func (s *progressSub) awaitRead() {
	want := s.read.Load()
	if s.handled.Load() >= want {
		return
	}
	timer := time.NewTimer(progressArrivalBudget)
	defer timer.Stop()
	for s.handled.Load() < want {
		select {
		case <-s.advanced:
		case <-s.ctx.Done():
			return
		case <-timer.C:
			return
		}
	}
}

func (s *progressSub) noteHandled() {
	s.handled.Add(1)
	select {
	case s.advanced <- struct{}{}:
	default:
	}
}

func (t *progressTracker) unregister(token string) {
	if sub := t.lookup(token); sub != nil {
		sub.awaitRead()
	}

	t.mu.Lock()
	sub := t.subs[token]
	if sub != nil {
		delete(t.subs, token)
		close(sub.ch)
	}
	t.mu.Unlock()

	if sub == nil {
		return
	}

	// Bound post-call drain time so a stalled downstream sink cannot hold
	// CallToolWithProgress or the upstream max_inflight semaphore indefinitely.
	drainTimer := time.NewTimer(progressDrainBudget)
	defer drainTimer.Stop()

	select {
	case <-sub.done:
		return
	case <-drainTimer.C:
		sub.cancel()
	}

	graceTimer := time.NewTimer(progressCancelGrace)
	defer graceTimer.Stop()
	select {
	case <-sub.done:
	case <-graceTimer.C:
	}
}

func (t *progressTracker) forward(sub *progressSub, sink ProgressSink) {
	defer func() {
		t.mu.Lock()
		delete(t.live, sub)
		t.mu.Unlock()
		close(sub.done)
	}()
	defer sub.cancel()
	for {
		select {
		case update, ok := <-sub.ch:
			if !ok || sub.ctx.Err() != nil {
				return
			}
			fwdCtx, cancel := context.WithTimeout(sub.ctx, progressSendTimeout)
			sink(fwdCtx, update)
			cancel()
		case <-sub.ctx.Done():
			return
		}
	}
}

// handleNotification dispatches upstream notifications/progress without blocking
// jsonrpc2's sequential notification loop.
func (t *progressTracker) handleNotification(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
	if t == nil || req == nil || req.Params == nil {
		return
	}
	token, ok := req.Params.ProgressToken.(string)
	if !ok || token == "" {
		return
	}
	update := ProgressUpdate{
		Progress: req.Params.Progress,
		Total:    req.Params.Total,
		Message:  req.Params.Message,
	}

	t.mu.RLock()
	sub := t.subs[token]
	if sub == nil {
		t.mu.RUnlock()
		return
	}
	select {
	case sub.ch <- update:
		sub.noteHandled()
		t.mu.RUnlock()
	default:
		sub.noteHandled()
		t.mu.RUnlock()
		if t.logger != nil {
			t.logger.Debug("dropped upstream progress notification due to slow downstream sink",
				"func", "pool.progressTracker.handleNotification",
				"server", t.server,
				"progress", update.Progress,
				"total", update.Total,
			)
		}
	}
}
