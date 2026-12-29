package doors_test

import (
	"cmp"
	"net/http"
	"time"
)

// row is one call and what each door makes of it, written as
// "sent class policy": how often the server received the call, what the caller
// sees, and the tier and answer of the policy ("-" when it was not asked).
type row struct {
	name  string
	tool  string // default "read"; "veiled" is hidden by the server's settings
	args  string // default {"n":1}
	fault fault
	// server is what the server's side of the world is like, beyond fault.
	server string // "", "dns", "refused", "certificate", "401", "403", "hidden", "no list", "list error"
	// change is what happens to the tool after the door has seen it:
	// "destructive", "reworded" (another definition of the same tier), "removed"
	// or "hidden".
	change string
	// when is when it happens: before the call (""), while the person is asked
	// ("asked"), or while the call waits for the server's only slot, which
	// another call holds ("queued").
	when      string
	silent    bool          // the server sends no notice of a change
	old       bool          // by the next call the door's list is older than it goes by
	wrongTier bool          // the caller says write for a read
	cancel    bool          // the caller gives up once the server has the call
	patience  time.Duration // the caller gives up this long after the server has the call
	answer    string        // what the person says when asked: "accept" or "decline"
	legacy    bool          // a server of an older protocol, with a session of its own
	scoped    bool          // the server has a session for each caller
	badLevel  bool          // the MCP request names a log level that is none
	question  bool          // the server asks the person before it answers
	unasked   bool          // the person would agree, and no door asks
	unwritten bool          // no policy is written, so each door goes by its own default
	// renews has the daemon sign in by OAuth and, as hub.Call does, send a refused
	// call again with another token. The handler the daemon ships never does.
	renews bool

	// line is the daemon's log line: outcome, cause, status, and "sent" if the
	// server may have run the call. passLine is passthrough's where it differs.
	line, passLine string
	httpLine       string // where the HTTP API's differs
	// httpStatus is the HTTP API's status and error code where it answers with
	// an error; "" is 200, or no answer because the caller gave up.
	httpStatus string
	// hubLine is the record hub.Call gives the program, where it differs. Beyond
	// what follows from want: the hub says "asked" where the daemon cannot ask
	// and says "refused" (both right), and "failed" for a call it did not send
	// where the daemon says "refused" (the daemon is right).
	hubLine    string
	reason     string // the last line's, at the meta door
	passReason string // the last line's, at passthrough

	want    map[string]string
	gets    map[string]string // the arguments that reached the server, where the row is about them
	differs map[string]string // door to why it is not what hub.Call does, and which is right
}

// all is the same expectation at every door.
func all(want string) map[string]string {
	return map[string]string{doorHub: want, doorMeta: want, doorHTTP: want, doorPassthrough: want}
}

// lineAt is the line the row expects at door.
func (r row) lineAt(door string) string {
	own := map[string]string{doorHub: r.hubLine, doorHTTP: r.httpLine, doorPassthrough: r.passLine}
	return cmp.Or(own[door], r.line)
}

// passing changes what passthrough is expected to do.
func passing(want map[string]string, other string) map[string]string {
	want[doorPassthrough] = other
	return want
}

const (
	noListing = "a server that did not connect gives the session no tools; hub.Call is right, it says why"
	noLimit   = "the daemon gives a call no time limit of its own; hub.Call is right, a call must end"
	noResend  = "hub.Call sends again when the server lost the session; hub.Call is right, the server did not run it"
	noAsking  = "the HTTP API cannot ask a person; right, it refuses"
	noMeta    = "hub.Call and the HTTP API take no _meta; both right"
	proxied   = "passthrough passes the arguments on as written; right for a proxy"
	protocol  = "a protocol error, not a tool error; hub.Call is right, a model reads a tool error"
	cut       = "the daemon cuts and pages; both right, a model has less room than a program"
	repeated  = "a repeated key reaches the server as written where no one is asked; hub.Call is right, " +
		"it leaves no doubt which value counts"
	unwrapped = "the daemon unwraps what a model sent wrong; both right, a program can send an object"
	relayed   = "the daemon relays the server's question to the person; right, hub.Call cannot yet"
	noRelay   = "the HTTP API cannot ask a person and blames the arguments for it; hub.Call is right, it says why"
	oneToken  = "hub.Call asks its token source for another and sends again; both right, " +
		"the daemon's token comes from the environment and there is no other"
	resendFailed = "the daemon says the call failed, hub.Call that the server cannot be reached; " +
		"both right, neither says it may have run"
	looksLate  = "it decides from the catalogue, and reads the old list only as it is about to send; hub.Call is right"
	describes  = "the daemon lists again and describes the tool as it is now; both right, a model can call again at once"
	ownDefault = "with no policy written the daemon allows a write and denies a destructive call, where hub.Call " +
		"asks; both right, each is the documented default"
	agentAsks = "with no policy written passthrough leaves the question to the agent; right, the agent asks by its own rules"
)

var rows = []row{
	{name: "an ordinary read", line: "ok sent",
		want: all("1 ok read:allow"), gets: all(`{"n":1}`)},
	{name: "a write that needs approval", httpStatus: "403", line: "refused", hubLine: "asked", tool: "write",
		passReason: "this client cannot ask the person",
		want:       all("0 needs_approval write:ask")},
	{name: "a write the person approves", httpStatus: "403", line: "ok sent", httpLine: "refused", tool: "write",
		answer: "accept",
		want: map[string]string{doorHub: "1 ok write:ask", doorMeta: "1 ok write:ask",
			doorHTTP: "0 needs_approval write:ask", doorPassthrough: "1 ok write:ask"},
		differs: map[string]string{doorHTTP: noAsking}},
	{name: "a write the person declines", httpStatus: "403", line: "refused", hubLine: "asked", tool: "write",
		answer: "decline", reason: "the person declined", passReason: "the person declined",
		want: all("0 needs_approval write:ask")},
	{name: "a hidden tool", httpStatus: "403 tool_hidden", line: "refused", hubLine: "failed", tool: "veiled", reason: "the server's settings hide the tool",
		want:    passing(all("0 hidden -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: "a hidden tool is not in the session at all; both right"}},
	{name: "a session-scoped server of an older protocol", line: "ok sent", legacy: true,
		want: all("1 ok read:allow")},
	{name: "refused by policy", httpStatus: "403", line: "refused", tool: "banned",
		want: all("0 refused read:deny")},
	{name: "the caller names the wrong tier", httpStatus: "400", line: "refused", passLine: "ok sent", hubLine: "ok sent", wrongTier: true,
		// hub.Call and passthrough take no tier.
		want: map[string]string{doorHub: "1 ok read:allow", doorMeta: "0 wrong_tier read:deny",
			doorHTTP: "0 wrong_tier read:deny", doorPassthrough: "1 ok read:allow"},
		differs: map[string]string{doorMeta: "hub.Call takes no tier; right, the client's own rules go by it",
			doorHTTP: "hub.Call takes no tier; right, the caller asked for that tier only"}},
	{name: "an unknown tool", httpStatus: "404", line: "refused", hubLine: "failed", tool: "nothing",
		want: all("0 unknown -")},
	{name: "a hidden server", httpStatus: "404", line: "refused", hubLine: "failed", server: "hidden",
		want: all("0 unknown -")},
	{name: "arguments the server rejects", line: "failed sent", tool: "read", fault: fault{invalid: true},
		reason: "the server refused the arguments",
		want: map[string]string{doorHub: "1 invalid_args read:allow", doorMeta: "1 invalid_args+schema read:allow",
			doorHTTP: "1 invalid_args+schema read:allow", doorPassthrough: "1 protocol:invalid_args read:allow"},
		differs: map[string]string{doorMeta: describes, doorHTTP: describes, doorPassthrough: "the server's error reaches the client as it is; right for a proxy"}},
	{name: "arguments the schema does not list", line: "ok sent", args: `{"n":1,"extra":"` + secret + `"}`,
		want:    passing(all("1 ok+note read:allow"), "1 ok read:allow"),
		differs: map[string]string{doorPassthrough: "passthrough says nothing about unlisted arguments; hub.Call is right"}},
	{name: "a definition that changed", httpStatus: "403", line: "refused", hubLine: "asked", change: "destructive",
		want: map[string]string{doorHub: "0 needs_approval destructive:ask", doorMeta: "0 wrong_tier destructive:deny",
			doorHTTP: "0 needs_approval destructive:ask", doorPassthrough: "0 needs_approval destructive:ask"},
		differs: map[string]string{doorMeta: "call_read is no longer the tool's tier; both right, neither sends"}},
	// A list that is not old yet is gone by, whatever the server has done since.
	{name: "a definition that changed without a notice, called at once", line: "ok sent", change: "destructive", silent: true,
		want: all("1 ok read:allow")},
	{name: "a definition that changed without a notice, the list old", httpStatus: "403", line: "refused", hubLine: "asked",
		change: "destructive", silent: true, old: true,
		want: map[string]string{doorHub: "0 needs_approval destructive:ask", doorMeta: "0 wrong_tier destructive:deny",
			doorHTTP: "0 changed destructive:ask", doorPassthrough: "0 needs_approval destructive:ask"},
		differs: map[string]string{doorMeta: "call_read is no longer the tool's tier; both right, neither sends",
			doorHTTP: looksLate}},
	// The policy allows the new definition too, so the call goes on under that one.
	{name: "a read reworded without a notice, the list old", line: "ok sent", change: "reworded", silent: true, old: true,
		want: all("1 ok read:allow")},
	{name: "signed out (401)", httpStatus: "401", line: "sign_in_required sign_in 401", fault: fault{status: http.StatusUnauthorized},
		want: all("1 sign_in read:allow")},
	{name: "403", httpStatus: "403", line: "failed forbidden 403", fault: fault{status: http.StatusForbidden},
		want: all("1 forbidden read:allow")},
	{name: "403 insufficient_scope", httpStatus: "401", line: "sign_in_required sign_in 403", fault: fault{status: http.StatusForbidden, scope: true},
		want: all("1 sign_in read:allow")},
	{name: "429 with Retry-After", httpStatus: "502", line: "failed http 429 sent", fault: fault{status: http.StatusTooManyRequests},
		want:    passing(all("1 failed read:allow"), "1 protocol:failed read:allow"),
		differs: map[string]string{doorPassthrough: protocol}},
	{name: "502", httpStatus: "502", line: "failed http 502 sent", fault: fault{status: http.StatusBadGateway},
		want:    passing(all("1 failed read:allow"), "1 protocol:failed read:allow"),
		differs: map[string]string{doorPassthrough: protocol}},
	{name: "a name that does not resolve", httpStatus: "502", line: "unavailable dns", passLine: "refused", server: "dns",
		want:    passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a refused connection", httpStatus: "502", line: "unavailable unreachable", passLine: "refused", server: "refused",
		want:    passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a certificate that is not trusted", httpStatus: "502", line: "unavailable tls", passLine: "refused", server: "certificate",
		want:    passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "401 when connecting", httpStatus: "401", line: "sign_in_required sign_in 401", passLine: "refused", server: "401",
		want:    passing(all("0 sign_in -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "403 when connecting", httpStatus: "403", line: "unavailable forbidden 403", passLine: "refused", server: "403",
		want:    passing(all("0 forbidden -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a session lost", httpStatus: "502", line: "unavailable http 404", hubLine: "ok sent", fault: fault{status: http.StatusNotFound, once: true},
		want: map[string]string{doorHub: "2 ok read:allow", doorMeta: "1 session_lost read:allow",
			doorHTTP: "1 session_lost read:allow", doorPassthrough: "1 session_lost read:allow"},
		differs: map[string]string{doorMeta: noResend, doorHTTP: noResend, doorPassthrough: noResend}},
	{name: "an answer that never comes", line: "cancelled sent", hubLine: "timeout timeout sent", fault: fault{hang: true}, patience: 2 * time.Second,
		want: map[string]string{doorHub: "1 timeout read:allow", doorMeta: "1 caller_gave_up read:allow",
			doorHTTP: "1 caller_gave_up read:allow", doorPassthrough: "1 caller_gave_up read:allow"},
		differs: map[string]string{doorMeta: noLimit, doorHTTP: noLimit, doorPassthrough: noLimit}},
	{name: "a cancelled caller", line: "cancelled sent", fault: fault{hang: true}, cancel: true,
		want: all("1 caller_gave_up read:allow")},
	{name: "the server's own tool error", line: "tool_error sent", fault: fault{toolError: true},
		want: all("1 tool_error read:allow")},
	{name: "a large answer", line: "ok sent", fault: fault{size: 200 << 10},
		want: map[string]string{doorHub: "1 ok read:allow", doorMeta: "1 ok+cut read:allow",
			doorHTTP: "1 ok+cut read:allow", doorPassthrough: "1 ok read:allow"},
		differs: map[string]string{doorMeta: cut, doorHTTP: cut}},
	{name: "an answer over 8 MiB", line: "ok sent", hubLine: "failed too_large 200 sent", fault: fault{size: 9 << 20},
		want: map[string]string{doorHub: "1 too_large read:allow", doorMeta: "1 ok+cut read:allow",
			doorHTTP: "1 ok+cut read:allow", doorPassthrough: "1 ok read:allow"},
		differs: map[string]string{doorMeta: "the daemon reads up to 64 MiB and pages; both right",
			doorHTTP:        "the daemon reads up to 64 MiB and pages; both right",
			doorPassthrough: "passthrough passes on up to 64 MiB; hub.Call is right to bound it sooner, a model reads all of it"}},
	{name: "an answer over 64 MiB", httpStatus: "502", line: "failed too_large sent", hubLine: "failed too_large 200 sent",
		fault: fault{size: 65 << 20},
		want:  all("1 too_large read:allow")},
	{name: "a server that asks with a bad URL", line: "failed sent", tool: "badurl", scoped: true,
		want: map[string]string{doorHub: "1 needs_input read:allow", doorMeta: "1 protocol:failed read:allow",
			doorHTTP: "1 invalid_args+schema read:allow", doorPassthrough: "1 protocol:invalid_args read:allow"},
		differs: map[string]string{doorMeta: protocol, doorHTTP: noRelay, doorPassthrough: protocol}},
	{name: "a log level that is not one", line: "refused", httpLine: "ok sent", hubLine: "ok sent", badLevel: true,
		reason: "the request is not valid", passReason: "the request is not valid",
		want: map[string]string{doorHub: "1 ok read:allow", doorMeta: "0 protocol:failed -",
			doorHTTP: "1 ok read:allow", doorPassthrough: "0 protocol:invalid_args -"},
		differs: map[string]string{doorMeta: noMeta, doorPassthrough: noMeta}},
	// The server's only slot is held by another call, so this one waits for it.
	{name: "a second call while one holds the only slot", line: "ok sent", when: "queued",
		want: all("1 ok read:allow")},

	// What reaches the server.
	{name: "an object sent as a string", line: "ok sent", tool: "shape", args: `{"o":"{\"a\":1}"}`,
		want: all("1 ok read:allow"), gets: passing(all(`{"o":{"a":1}}`), `{"o":"{\"a\":1}"}`),
		differs: map[string]string{doorPassthrough: proxied}},
	{name: "all arguments sent as one string", line: "ok sent", hubLine: "failed", args: `"{\"n\":1}"`,
		want: map[string]string{doorHub: "0 invalid_args -", doorMeta: "1 ok read:allow",
			doorHTTP: "1 ok read:allow", doorPassthrough: "1 ok read:allow"},
		gets: map[string]string{doorHub: "", doorMeta: `{"n":1}`, doorHTTP: `{"n":1}`,
			doorPassthrough: `"{\"n\":1}"`},
		differs: map[string]string{doorMeta: unwrapped, doorHTTP: unwrapped, doorPassthrough: proxied}},
	{name: "arguments that are not an object", httpStatus: "400", line: "refused", passLine: "ok sent", hubLine: "failed", args: `[1]`,
		want: passing(all("0 invalid_args -"), "1 ok read:allow"), gets: passing(all(""), `[1]`),
		differs: map[string]string{doorPassthrough: proxied}},
	// The server takes it: no door checks a value against the schema.
	{name: "an argument of another type than the schema says", line: "ok sent", args: `{"n":"x"}`,
		want: all("1 ok read:allow"), gets: all(`{"n":"x"}`)},
	{name: "a name given twice", line: "ok sent", args: `{"n":1,"n":2}`,
		want: all("1 ok read:allow"),
		gets: map[string]string{doorHub: `{"n":2}`, doorMeta: `{"n":1,"n":2}`,
			doorHTTP: `{"n":1,"n":2}`, doorPassthrough: `{"n":1,"n":2}`},
		differs: map[string]string{doorMeta: repeated, doorHTTP: repeated, doorPassthrough: repeated}},
	{name: "a name given twice, in a write that needs approval", httpStatus: "400", line: "refused", hubLine: "failed", tool: "write",
		args: `{"n":1,"n":2}`, answer: "accept", unasked: true,
		want: all("0 invalid_args write:ask")},

	// A call that changes data.
	{name: "a destructive call the person approves", httpStatus: "403", line: "ok sent", httpLine: "refused", tool: "erase",
		answer: "accept",
		want: map[string]string{doorHub: "1 ok destructive:ask", doorMeta: "1 ok destructive:ask",
			doorHTTP: "0 needs_approval destructive:ask", doorPassthrough: "1 ok destructive:ask"},
		differs: map[string]string{doorHTTP: noAsking}},
	// The HTTP API asks no one, so there the tool stays as it was.
	{name: "a definition that changed while the person was asked", httpStatus: "403", line: "refused", hubLine: "asked",
		tool: "write", answer: "accept", change: "destructive", when: "asked",
		want: map[string]string{doorHub: "0 needs_approval destructive:ask", doorMeta: "0 wrong_tier destructive:deny",
			doorHTTP: "0 needs_approval write:ask", doorPassthrough: "0 needs_approval destructive:ask"},
		differs: map[string]string{doorMeta: "call_write is no longer the tool's tier; both right, neither sends",
			doorHTTP: noAsking}},
	// The tier stays, so only the definition tells that the approval is void.
	{name: "a write reworded while the person was asked", httpStatus: "403", line: "refused", hubLine: "asked",
		tool: "write", answer: "accept", change: "reworded", when: "asked",
		want: all("0 needs_approval write:ask")},
	{name: "a write reworded without a notice while the person was asked", httpStatus: "403", line: "refused", hubLine: "asked",
		tool: "write", answer: "accept", change: "reworded", when: "asked", silent: true, old: true,
		want: map[string]string{doorHub: "0 needs_approval write:ask", doorMeta: "0 changed write:ask",
			doorHTTP: "0 needs_approval write:ask", doorPassthrough: "0 needs_approval write:ask"},
		differs: map[string]string{doorMeta: looksLate}},
	{name: "a tool the server removed", httpStatus: "404", line: "refused", hubLine: "failed", change: "removed",
		want: all("0 unknown -")},
	{name: "a tool hidden while its call waits for the slot", httpStatus: "403 tool_hidden", line: "refused", hubLine: "failed",
		change: "hidden", when: "queued",
		want: all("0 hidden read:allow")},
	{name: "a read that turns destructive while its call waits for the slot", httpStatus: "403", line: "refused", hubLine: "failed",
		change: "destructive", when: "queued",
		want: all("0 changed read:allow")},
	// The HTTP API asks no one, so these two writes never wait there.
	{name: "an approved write that turns destructive while its call waits for the slot", httpStatus: "403", line: "refused",
		hubLine: "failed", tool: "write", answer: "accept",
		change: "destructive", when: "queued",
		want: map[string]string{doorHub: "0 changed write:ask", doorMeta: "0 changed write:ask",
			doorHTTP: "0 needs_approval write:ask", doorPassthrough: "0 changed write:ask"},
		differs: map[string]string{doorHTTP: noAsking}},
	{name: "an approved write reworded while its call waits for the slot", httpStatus: "403", line: "refused",
		hubLine: "failed", tool: "write", answer: "accept",
		change: "reworded", when: "queued",
		want: map[string]string{doorHub: "0 changed write:ask", doorMeta: "0 changed write:ask",
			doorHTTP: "0 needs_approval write:ask", doorPassthrough: "0 changed write:ask"},
		differs: map[string]string{doorHTTP: noAsking}},
	{name: "a write, no policy written", line: "ok sent", hubLine: "asked", tool: "write", unwritten: true,
		want: map[string]string{doorHub: "0 needs_approval write:ask", doorMeta: "1 ok write:allow",
			doorHTTP: "1 ok write:allow", doorPassthrough: "1 ok -"},
		differs: map[string]string{doorMeta: ownDefault, doorHTTP: ownDefault, doorPassthrough: agentAsks}},
	{name: "a destructive call, no policy written", httpStatus: "403", line: "refused", hubLine: "asked", passLine: "ok sent",
		tool: "erase", unwritten: true,
		want: map[string]string{doorHub: "0 needs_approval destructive:ask", doorMeta: "0 refused destructive:deny",
			doorHTTP: "0 refused destructive:deny", doorPassthrough: "1 ok -"},
		differs: map[string]string{doorMeta: ownDefault, doorHTTP: ownDefault, doorPassthrough: agentAsks}},

	// A server that fails.
	{name: "a server that cannot list its tools", httpStatus: "502", line: "unavailable http 502", passLine: "refused",
		server: "no list", want: passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a server without sessions that cannot list its tools", httpStatus: "502", line: "unavailable http 502", passLine: "refused",
		server: "no list", scoped: true, want: passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a server that answers the tool list with an error", httpStatus: "502", line: "unavailable protocol",
		hubLine: "unavailable protocol 200", passLine: "refused", server: "list error",
		want:    passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a server that dies during the call", httpStatus: "502", line: "failed network sent", fault: fault{die: true},
		want:    passing(all("1 failed read:allow"), "1 protocol:failed read:allow"),
		differs: map[string]string{doorPassthrough: protocol}},
	{name: "a session lost again and again", httpStatus: "502", line: "unavailable http 404",
		fault: fault{status: http.StatusNotFound},
		want: map[string]string{doorHub: "2 unreachable read:allow", doorMeta: "1 session_lost read:allow",
			doorHTTP: "1 session_lost read:allow", doorPassthrough: "1 session_lost read:allow"},
		differs: map[string]string{doorMeta: noResend, doorHTTP: noResend, doorPassthrough: noResend}},
	{name: "a token refused once", httpStatus: "401", line: "sign_in_required sign_in 401", hubLine: "ok sent",
		fault: fault{token: true},
		want: map[string]string{doorHub: "2 ok read:allow", doorMeta: "1 sign_in read:allow",
			doorHTTP: "1 sign_in read:allow", doorPassthrough: "1 sign_in read:allow"},
		differs: map[string]string{doorMeta: oneToken, doorHTTP: oneToken, doorPassthrough: oneToken}},
	// A call whose token was refused is sent again, and it is the second sending
	// that says whether the server may have run it.
	{name: "a token refused, and the connection cut as the call is sent again", httpStatus: "502",
		line: "failed network sent", renews: true, fault: fault{token: true, die: true},
		want:    passing(all("2 failed read:allow"), "2 protocol:failed read:allow"),
		differs: map[string]string{doorPassthrough: protocol}},
	{name: "a token refused for its scope, and the connection cut as the call is sent again", httpStatus: "502",
		line: "failed network sent", renews: true, fault: fault{token: true, scope: true, die: true},
		want:    passing(all("2 failed read:allow"), "2 protocol:failed read:allow"),
		differs: map[string]string{doorPassthrough: protocol}},
	{name: "a token refused, and no connection to send the call again", httpStatus: "502",
		line: "failed unreachable", hubLine: "unavailable unreachable", renews: true,
		fault: fault{token: true, noRedial: true},
		want: map[string]string{doorHub: "1 unreachable read:allow", doorMeta: "1 failed read:allow",
			doorHTTP: "1 failed read:allow", doorPassthrough: "1 protocol:failed read:allow"},
		differs: map[string]string{doorMeta: resendFailed, doorHTTP: resendFailed, doorPassthrough: protocol}},
	{name: "a token refused for its scope, and no connection to send the call again", httpStatus: "502",
		line: "failed unreachable", hubLine: "unavailable unreachable", renews: true,
		fault: fault{token: true, scope: true, noRedial: true},
		want: map[string]string{doorHub: "1 unreachable read:allow", doorMeta: "1 failed read:allow",
			doorHTTP: "1 failed read:allow", doorPassthrough: "1 protocol:failed read:allow"},
		differs: map[string]string{doorMeta: resendFailed, doorHTTP: resendFailed, doorPassthrough: protocol}},
	{name: "a server that asks a question before it answers", line: "ok sent", httpLine: "failed sent",
		hubLine: "failed sent", tool: "confirm", scoped: true, answer: "accept", question: true,
		want: map[string]string{doorHub: "1 needs_input read:allow", doorMeta: "2 ok read:allow",
			doorHTTP: "1 invalid_args+schema read:allow", doorPassthrough: "2 ok read:allow"},
		differs: map[string]string{doorMeta: relayed, doorHTTP: noRelay, doorPassthrough: relayed}},
}
