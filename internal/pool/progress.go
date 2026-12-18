package pool

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	progressQueueSize   = 32
	progressSendTimeout = 2 * time.Second
	progressDrainBudget = 100 * time.Millisecond
	progressCancelGrace = 50 * time.Millisecond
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
}

type progressTracker struct {
	server string
	logger *slog.Logger

	seq  atomic.Uint64
	mu   sync.RWMutex
	subs map[string]*progressSub
}

func newProgressTracker(server string, logger *slog.Logger) *progressTracker {
	return &progressTracker{
		server: server,
		logger: logger,
		subs:   make(map[string]*progressSub),
	}
}

func (t *progressTracker) register(ctx context.Context, sink ProgressSink) (string, func()) {
	// Always mint a string token because go-sdk's CallToolParams.SetProgressToken
	// rejects float64 and panics on unsupported numeric types.
	token := "hub-prog-" + strconv.FormatUint(t.seq.Add(1), 10)
	subCtx, subCancel := context.WithCancel(ctx)
	sub := &progressSub{
		ctx:    subCtx,
		cancel: subCancel,
		ch:     make(chan ProgressUpdate, progressQueueSize),
		done:   make(chan struct{}),
	}

	t.mu.Lock()
	t.subs[token] = sub
	t.mu.Unlock()

	go t.forward(sub, sink)

	var once sync.Once
	return token, func() {
		once.Do(func() {
			t.unregister(token)
		})
	}
}

func (t *progressTracker) unregister(token string) {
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
	defer close(sub.done)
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
		t.mu.RUnlock()
	default:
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
