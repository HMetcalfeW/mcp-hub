package hub

import (
	"errors"
	"fmt"
	"time"
)

// The errors a caller can act on; test with errors.Is. An error's text names
// the server, what went wrong and what to do next, and quotes nothing the server
// wrote. The server's own error is a *jsonrpc.Error that errors.As finds.
var (
	ErrClosed         = errors.New("hub: closed")
	ErrInvalidServer  = errors.New("hub: invalid server")
	ErrUnknownTool    = errors.New("hub: unknown tool")
	ErrHiddenTool     = errors.New("hub: hidden tool") // matches ErrUnknownTool too
	ErrToolChanged    = errors.New("hub: the tool's definition changed")
	ErrInvalidArgs    = errors.New("hub: invalid arguments")
	ErrSignInRequired = errors.New("hub: sign-in required")
	ErrUnavailable    = errors.New("hub: server unavailable")
	ErrServer         = errors.New("hub: the server returned an error")
	ErrNoAnswer       = errors.New("hub: the request was sent and its answer is unknown")
	ErrTooLarge       = errors.New("hub: response over the size limit")
	ErrNeedsInput     = errors.New("hub: the server asked for input the hub cannot relay")
)

// RefusedError is a call the policy refused. Nothing was sent.
type RefusedError struct{ ID, Reason, Rule string }

func (e *RefusedError) Error() string {
	return "hub: refused " + e.ID + ": " + e.Reason + "; do not call it again as it is"
}

// ApprovalError is a call that needs a person. Nothing was sent.
type ApprovalError struct {
	Tool     Tool
	Reason   string
	Unlisted []string // as PolicyCall.Unlisted
	State    string   // pass back as CallRequest.Approval; one use
	Expires  time.Time
}

func (e *ApprovalError) Error() string {
	return "hub: approval needed for " + e.Tool.ID + ": " + e.Reason +
		"; ask a person, then call again with CallRequest.Approval set to ApprovalError.State"
}

// CallError is a call that failed after it was allowed.
type CallError struct {
	ID   string
	Sent bool // it may have run; do not send it again without asking
	Err  error
}

func (e *CallError) Error() string { return "hub: call " + e.ID + ": " + e.Err.Error() }

// Unwrap returns the cause.
func (e *CallError) Unwrap() error { return e.Err }

// serverError words a failure for one server. Its causes keep their own text,
// which may quote what the server wrote, so it is not part of this one.
type serverError struct {
	server, what, next string
	causes             []error
}

func (e *serverError) Error() string {
	return fmt.Sprintf("server %q: %s; %s", e.server, e.what, e.next)
}

func (e *serverError) Unwrap() []error { return e.causes }

func failed(server, what, next string, causes ...error) error {
	return &serverError{server: server, what: what, next: next, causes: causes}
}

func errClosed() error {
	return fmt.Errorf("%w; make a new hub with New", ErrClosed)
}

func unknownTool(server, what string) error {
	return failed(server, what, "search for the tool again", ErrUnknownTool)
}

func toolChanged(server, tool string) error {
	return failed(server, fmt.Sprintf("the definition of tool %q changed during the call", tool),
		"read the tool again and call again", ErrToolChanged)
}
