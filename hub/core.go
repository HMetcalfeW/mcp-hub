package hub

// The hub's side of the shared core: what it gives it, in the core's types, and
// what it makes of the answers.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/auth"
	"github.com/HMetcalfeW/mcp-hub/internal/core"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// coreServer is s under the limits resolved for it. Connect, List, Fresh and
// RetryMax go to the pool, see pooledLink; Call and Decide stay with the hub.
func (h *Hub) coreServer(s Server, limits Limits) core.Server {
	out := core.Server{
		Spec: pool.UpstreamSpec{
			Name:          s.Name,
			Transport:     pool.TransportHTTP,
			URL:           s.URL,
			MaxInflight:   limits.Inflight,
			ResponseBytes: limits.ResponseBytes,
		},
		Transport:        s.Transport,
		Tags:             s.Tags,
		Accepted:         s.Accepted,
		TrustAnnotations: s.TrustAnnotations,
		Filter:           s.filter(),
		Tools:            limits.Tools,
		DefinitionBytes:  limits.DefinitionBytes,
	}
	if s.Tokens != nil {
		out.Tokens = tokens{h: h, src: s.Tokens}
	}
	return out
}

// pooledLink is a link to s over a pool of its own, for its own limits.
func (h *Hub) pooledLink(s core.Server, limits Limits) *core.Conn {
	name := s.Spec.Name
	l := core.NewConn(s, core.ConnOptions{
		Ctx:     h.ctx,
		Spawn:   h.spawn,
		Log:     func(level slog.Level, msg string, kv ...any) { h.log(Level(level), msg, kv...) },
		Changed: func() { h.changed(name) },
		OverLimit: func(tools int) {
			h.log(LevelWarn, "tools left out: the server lists more than Limits.Tools", "server", name, "tools", tools)
		},
		Gens: &h.gens,
	})
	// A program that asked to hear of changes hears of an announced one without
	// having to ask for the list.
	var events *pool.UpstreamEventCallbacks
	if h.opts.Changed != nil {
		events = &pool.UpstreamEventCallbacks{OnToolListChanged: func(string, string) { l.Relist() }}
	}
	l.Pool = pool.New(pool.Options{
		ClientInfo:       &mcp.Implementation{Name: h.opts.Name, Version: h.opts.Version},
		Logger:           h.logger,
		Events:           events,
		ConnectTimeout:   limits.Connect,
		ListToolsTimeout: limits.List,
		Fresh:            limits.Fresh,
		RetryMax:         limits.RetryMax,
		MaxTools:         readBound(limits.Tools),
		CloseGrace:       h.closeGrace,
		NeutralHints:     true,
		ToolsOnly:        true,
		NoInputRounds:    true,
	})
	return l
}

// readBound is how many tools are read from a server that may use n. The rest
// are counted, so that a person can be told what is missing, and a hidden tool
// can be shown again without a new read.
func readBound(n int) int {
	return 10 * min(n, math.MaxInt/10)
}

// tokens is a program's TokenSource as the core asks it. It is used as a value,
// so that == on two of them compares the program's own values.
type tokens struct {
	h   *Hub
	src TokenSource
}

func (t tokens) Token(ctx context.Context) (token string, err error) {
	err = t.ask(func() (err error) {
		token, err = t.src.Token(ctx)
		return err
	})
	return token, err
}

func (t tokens) Rejected(ctx context.Context, token string, r auth.Rejection) error {
	return t.ask(func() error { return t.src.Rejected(ctx, token, Rejection(r)) })
}

// ask runs a method of the program's source. Close waits for it, a panic becomes
// an error, and ErrUnavailable is also said the core's way.
func (t tokens) ask(method func() error) (err error) {
	if t.h.background.add("token source") {
		defer t.h.background.done("token source")
	}
	defer func() {
		if recover() != nil {
			t.h.log(LevelError, "recovered from a panic", "task", "token source")
			err = errors.New("the token source panicked")
		}
	}()
	if err = method(); errors.Is(err, ErrUnavailable) {
		err = errors.Join(auth.ErrLater, err)
	}
	return err
}

// serverStatus is s in the public type. Why tools are left out is worded here,
// for the words name Limits.Tools.
func serverStatus(s core.Status) ServerStatus {
	out := ServerStatus{
		Name:            s.Name,
		State:           State(s.State),
		Reason:          s.Reason,
		Cause:           Cause(s.Cause),
		HTTPStatus:      s.HTTPStatus,
		Tools:           s.Tools,
		Hidden:          s.Hidden,
		Unmatched:       s.Unmatched,
		OverLimit:       s.OverLimit,
		Unusable:        s.Unusable,
		Listed:          s.Listed,
		NextTry:         s.NextTry,
		ProtocolVersion: s.ProtocolVersion,
		ServerInfo:      ServerInfo(s.ServerInfo),
	}
	if out.Reason == "" {
		out.Reason = leftOut(s.OverLimit, s.TooLarge, s.Unusable)
	}
	return out
}

// leftOut says which of a server's tools cannot be used.
func leftOut(over, tooLarge, unusable int) string {
	var why []string
	if over > 0 {
		why = append(why, fmt.Sprintf("%d tools left out: over Limits.Tools", over))
	}
	if tooLarge > 0 {
		why = append(why, fmt.Sprintf("%d tools left out: definition over the size limit", tooLarge))
	}
	if unusable > 0 {
		why = append(why, fmt.Sprintf("%d tools left out: name missing or listed twice, or definition unreadable", unusable))
	}
	return strings.Join(why, "; ")
}
