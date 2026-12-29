// Package hub connects one program to many MCP servers over HTTP and gives it
// one catalogue, one search and one guarded call path over all of them.
//
// Every option's zero value is the safe one: a tool call needs a person's
// approval unless a person accepted the tool's definition as read-only, and a
// server's own word for that is not believed. The package reads no file and no
// environment variable, except that a Server without a Transport honours the
// proxy variables as net/http does. It starts no goroutine until a server is
// used, and leaves none after Close.
//
// Set fields by name in composite literals: later versions add fields.
//
// # The life of a call
//
//  1. Call finds the server and the tool, reading the server's list if needed.
//  2. The arguments are encoded anew, so that all read the same ones.
//  3. The tool is classified, and obvious slips in the arguments are repaired.
//  4. The Policy is asked, once: Refuse, Ask or Allow.
//  5. For Ask, an ApprovalError goes back and nothing is sent; the program asks
//     a person and calls again with its State.
//  6. The call waits for one of the server's Limits.Inflight slots.
//  7. With the slot held, the server, its settings and the definition must still
//     be what the Policy saw.
//  8. The request is sent once, and again only if the server said it did not run
//     it: a refused token, or a lost session.
//  9. Observe gets one CallRecord, whatever happened.
//
// # Sign-in
//
// The package signs nobody in. A Server's TokenSource is asked for a token for
// every request, which goes out as a bearer token to the server's own origin
// only. A server that refuses it, with 401 or with 403 for insufficient_scope,
// is told to Rejected; when that returns nil and the next token differs, the
// request is sent once more. Otherwise the call fails with ErrSignInRequired,
// the server's State is sign_in_required at once, and the program signs the
// person in its own way. A TokenSource whose error wraps ErrUnavailable says to
// try later instead.
//
// # Search
//
// Search returns the best 20 matches, or SearchRequest.Limit of them. With a
// negative Limit, -1 for one, it returns every match, and with an empty Query
// that is every tool.
//
// # Errors
//
// Test with errors.Is and errors.As. An error's text names the server, what went
// wrong and what to do next, and quotes nothing the server wrote.
//
//	RefusedError       the Policy refused; nothing was sent
//	ApprovalError      a person has to agree; nothing was sent
//	ErrUnknownTool     no such server or tool: search again
//	ErrToolChanged     the definition changed: read it and call again
//	ErrInvalidArgs     correct the arguments
//	ErrSignInRequired  sign in to the server and call again
//	ErrUnavailable     the server cannot be used now
//	ErrServer          the server answered with an error, which errors.As finds
//	                   as a *jsonrpc.Error
//	ErrNoAnswer        sent, and the answer is unknown: check before repeating
//	ErrTooLarge        a response is over Limits.ResponseBytes
//	ErrNeedsInput      the server asked for input, which is not relayed
//	ErrInvalidServer   SetServers was given a server it cannot use
//	ErrClosed          the hub is closed
//
// ServerError is in every error that concerns one server and gives its HTTP
// status and its Cause: dns, unreachable, tls, timeout, network, http, protocol,
// too_large, sign_in, forbidden or closed. Of a connect or a tool list that
// failed, the status is given only when it is not a success: one that was
// answered wrongly, or with too much, has Cause protocol or too_large and
// HTTPStatus 0. CallError is a call that failed after it was allowed; its Sent
// says whether the server may have run it. A tool that ran and reports failure
// is no error: its result has IsError set.
//
// # A tool is missing
//
// Status, and SearchResult.Unavailable, say for each server its State, Cause
// and Reason, when its list was read and when it is tried next. A listed server
// also counts what it leaves out: OverLimit, Unusable, and in Reason the
// definitions over Limits.DefinitionBytes. No tools and StateIdle means that
// nothing has used the server yet.
//
// # A call was refused
//
// RefusedError and the CallRecord carry the Policy's Rule and Reason. A record
// with Outcome "refused" and no Rule comes from a Policy that panicked, was
// late or gave none. Other outcomes say what stopped the call; Cause and
// HTTPStatus say why a server could not be used. The LogFunc hears of servers,
// not of single calls.
//
// # An example
//
//	h, err := hub.New(hub.Options{Name: "example", Version: "1.0.0"})
//	if err != nil {
//		return err
//	}
//	defer h.Close(ctx)
//	if err := h.SetServers([]hub.Server{{Name: "notes", URL: url}}); err != nil {
//		return err
//	}
//	found, err := h.Search(ctx, hub.SearchRequest{Query: "add a note"})
//	if err != nil || len(found.Matches) == 0 {
//		return err
//	}
//	call := hub.CallRequest{ID: found.Matches[0].Tool.ID, Args: []byte(`{"text":"milk"}`)}
//	res, err := h.Call(ctx, call)
//	var ask *hub.ApprovalError
//	if errors.As(err, &ask) {
//		// Show ask.Tool, call.Args and ask.Reason to a person, then:
//		call.Approval = ask.State
//		res, err = h.Call(ctx, call)
//	}
//
// The package's Example runs this against a server.
package hub
