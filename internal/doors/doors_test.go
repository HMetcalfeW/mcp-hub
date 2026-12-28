// Package doors_test sends the same calls through the four ways into a server:
// hub.Call, and the daemon's meta tools, HTTP API and passthrough. It holds what
// each does today. Where one does another thing than hub.Call, the row says so,
// and which is right, so that a change shows which differences it removes.
//
// A difference that starts with "FAULT" is one that can hurt: the row holds what
// happens today, and whoever fixes it changes the row.
//
// To add a case, add one entry to rows.
package doors_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/HMetcalfeW/mcp-hub/hub"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/daemon"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

const (
	doorHub         = "hub"
	doorMeta        = "meta"
	doorHTTP        = "http"
	doorPassthrough = "passthrough"
)

var doors = []string{doorHub, doorMeta, doorHTTP, doorPassthrough}

// secret is an argument value and a result that must reach no log line.
const secret = "s3cret-value"

// row is one call and what each door makes of it, written as
// "sent class policy": how often the server received the call, what the caller
// sees, and the tier and answer of the policy ("-" when it was not asked).
type row struct {
	name  string
	tool  string // default "read"; "veiled" is hidden by the server's settings
	args  string // default {"n":1}
	fault fault
	// server is what the server's side of the world is like, beyond fault.
	server string // "", "dns", "refused", "certificate", "401", "403", "hidden", "no list"
	// change is what happens to the tool after the door has seen it:
	// "destructive", "removed" or "hidden".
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
	unchecked = "FAULT: the daemon does not compare the definition again after the wait for a slot, " +
		"so a tool that turned destructive meanwhile runs unapproved; hub.Call is right"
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
		want: map[string]string{doorHub: "1 invalid_args read:allow", doorMeta: "1 invalid_args read:allow",
			doorHTTP: "1 invalid_args read:allow", doorPassthrough: "1 protocol:invalid_args read:allow"},
		differs: map[string]string{doorPassthrough: "the server's error reaches the client as it is; right for a proxy"}},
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
			doorHTTP: "0 failed destructive:ask", doorPassthrough: "0 needs_approval destructive:ask"},
		differs: map[string]string{doorMeta: "call_read is no longer the tool's tier; both right, neither sends",
			doorHTTP: "it decides from the catalogue, and reads the old list only as it is about to send; hub.Call is right"}},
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
	// The daemon's line has no status where connecting failed; the hub's record
	// has it, and is right.
	{name: "401 when connecting", httpStatus: "401", line: "sign_in_required sign_in", hubLine: "sign_in_required sign_in 401",
		passLine: "refused", server: "401",
		want:    passing(all("0 sign_in -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "403 when connecting", httpStatus: "403", line: "unavailable forbidden", hubLine: "unavailable forbidden 403",
		passLine: "refused", server: "403",
		want:    passing(all("0 forbidden -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a session lost", httpStatus: "502", line: "failed http 404", hubLine: "ok sent", fault: fault{status: http.StatusNotFound, once: true},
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
	{name: "an answer over 8 MiB", line: "ok sent", hubLine: "failed too_large sent", fault: fault{size: 9 << 20},
		want: map[string]string{doorHub: "1 too_large read:allow", doorMeta: "1 ok+cut read:allow",
			doorHTTP: "1 ok+cut read:allow", doorPassthrough: "1 ok read:allow"},
		differs: map[string]string{doorMeta: "the daemon reads up to 64 MiB and pages; both right",
			doorHTTP:        "the daemon reads up to 64 MiB and pages; both right",
			doorPassthrough: "passthrough passes on up to 64 MiB; hub.Call is right to bound it sooner, a model reads all of it"}},
	{name: "an answer over 64 MiB", httpStatus: "502", line: "failed too_large sent", fault: fault{size: 65 << 20},
		want: all("1 too_large read:allow")},
	{name: "a server that asks with a bad URL", line: "failed sent", tool: "badurl", scoped: true,
		want: map[string]string{doorHub: "1 needs_input read:allow", doorMeta: "1 protocol:failed read:allow",
			doorHTTP: "1 invalid_args read:allow", doorPassthrough: "1 protocol:invalid_args read:allow"},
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
	{name: "a tool the server removed", httpStatus: "404", line: "refused", hubLine: "failed", change: "removed",
		want: all("0 unknown -")},
	{name: "a tool hidden while its call waits for the slot", httpStatus: "403 tool_hidden", line: "refused", hubLine: "failed",
		change: "hidden", when: "queued",
		want: all("0 hidden read:allow")},
	{name: "a read that turns destructive while its call waits for the slot", line: "ok sent", hubLine: "failed",
		change: "destructive", when: "queued",
		want: map[string]string{doorHub: "0 changed read:allow", doorMeta: "1 ok read:allow",
			doorHTTP: "1 ok read:allow", doorPassthrough: "1 ok read:allow"},
		differs: map[string]string{doorMeta: unchecked, doorHTTP: unchecked, doorPassthrough: unchecked}},
	{name: "an approved write that turns destructive while its call waits for the slot", httpStatus: "403", line: "ok sent",
		httpLine: "refused", hubLine: "failed", tool: "write", answer: "accept",
		change: "destructive", when: "queued",
		want: map[string]string{doorHub: "0 changed write:ask", doorMeta: "1 ok write:ask",
			doorHTTP: "0 needs_approval write:ask", doorPassthrough: "1 ok write:ask"},
		differs: map[string]string{doorMeta: unchecked, doorHTTP: noAsking, doorPassthrough: unchecked}},

	// A server that fails.
	// The daemon's line does not say why the list could not be read; the hub's
	// record does, and is right.
	{name: "a server that cannot list its tools", httpStatus: "502", line: "unavailable", passLine: "refused",
		hubLine: "unavailable http 502", server: "no list",
		want:    passing(all("0 unreachable -"), "0 unknown -"),
		differs: map[string]string{doorPassthrough: noListing}},
	{name: "a server that dies during the call", httpStatus: "502", line: "failed network sent", fault: fault{die: true},
		want:    passing(all("1 failed read:allow"), "1 protocol:failed read:allow"),
		differs: map[string]string{doorPassthrough: protocol}},
	// The hub's record says "unavailable" and the daemon's line "failed"; the hub
	// is right, the server ran nothing.
	{name: "a session lost again and again", httpStatus: "502", line: "failed http 404", hubLine: "unavailable http 404",
		fault: fault{status: http.StatusNotFound},
		want: map[string]string{doorHub: "2 unreachable read:allow", doorMeta: "1 session_lost read:allow",
			doorHTTP: "1 session_lost read:allow", doorPassthrough: "1 session_lost read:allow"},
		differs: map[string]string{doorMeta: noResend, doorHTTP: noResend, doorPassthrough: noResend}},
	{name: "a token refused once", httpStatus: "401", line: "sign_in_required sign_in 401", hubLine: "ok sent",
		fault: fault{token: true},
		want: map[string]string{doorHub: "2 ok read:allow", doorMeta: "1 sign_in read:allow",
			doorHTTP: "1 sign_in read:allow", doorPassthrough: "1 sign_in read:allow"},
		differs: map[string]string{doorMeta: oneToken, doorHTTP: oneToken, doorPassthrough: oneToken}},
	{name: "a server that asks a question before it answers", line: "ok sent", httpLine: "failed sent",
		hubLine: "failed sent", tool: "confirm", scoped: true, answer: "accept", question: true,
		want: map[string]string{doorHub: "1 needs_input read:allow", doorMeta: "2 ok read:allow",
			doorHTTP: "1 invalid_args read:allow", doorPassthrough: "2 ok read:allow"},
		differs: map[string]string{doorMeta: relayed, doorHTTP: noRelay, doorPassthrough: relayed}},
}

func TestDoors(t *testing.T) {
	marked := 0
	for _, r := range rows {
		for _, door := range doors {
			core := func(d string) string { return r.want[d] + " " + r.gets[d] }
			_, isMarked := r.differs[door]
			require.Equal(t, core(door) != core(doorHub), isMarked,
				"%s, %s: a row marks exactly the doors that differ from hub.Call", r.name, door)
			if isMarked {
				marked++
			}
		}
	}
	t.Logf("%d rows, %d marked differences", len(rows), marked)

	for _, r := range rows {
		for _, door := range doors {
			t.Run(r.name+"/"+door, func(t *testing.T) {
				// A queued row looks for its call among all goroutines, so it runs alone.
				if r.when != "queued" {
					t.Parallel()
				}
				assert.Equal(t, r.want[door], run(t, r, door))
			})
		}
	}
}

// run makes the row's call through door and says what happened.
func run(t *testing.T, r row, door string) string {
	t.Helper()
	srv := startServer(t, r.legacy, r.scoped, r.silent)
	srv.noList.Store(r.server == "no list")
	url := srv.url
	switch r.server {
	case "401":
		srv.down.Store(http.StatusUnauthorized)
	case "403":
		srv.down.Store(http.StatusForbidden)
	case "dns":
		url = "https://no-such-host.invalid/mcp"
	case "refused":
		l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		url = "http://" + l.Addr().String() + "/mcp"
		require.NoError(t, l.Close())
	case "certificate":
		ts := httptest.NewUnstartedServer(http.NotFoundHandler())
		ts.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
		ts.StartTLS()
		t.Cleanup(ts.Close)
		url = ts.URL
	}
	name := "s"
	if r.tool == "" {
		r.tool = "read"
	}
	if r.args == "" {
		r.args = `{"n":1}`
	}
	id := name + "__" + r.tool

	var c caller
	if door == doorHub {
		c = hubCaller(t, url, r)
	} else {
		c = daemonCaller(t, door, url, r)
	}

	// change does to the tool what the row says, and returns once the door goes by it.
	change := func() {
		switch r.change {
		case "destructive":
			srv.destroy(r.tool)
		case "removed":
			srv.mcp.RemoveTools(r.tool)
		case "hidden":
			c.hide(t, r.tool)
			return
		}
		switch {
		case !r.silent:
			c.awaitChange(t, id, r.change)
		case r.old:
			c.age()
		}
	}
	// The call made first gives the door a list and a connection, which hears of a
	// change. The HTTP API asks no one, so it cannot make a write first.
	if r.change != "" && r.when != "queued" && (r.when != "asked" || door != doorHTTP) {
		require.Equal(t, "ok", c.call(t.Context(), id, r.args, r.wrongTier))
		if r.when == "" {
			change()
		}
		c.forget()
		srv.forget()
	}
	if r.when == "asked" {
		c.whileAsked(sync.OnceFunc(change))
	}
	srv.fault.Store(&r.fault)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if r.cancel || r.patience > 0 {
		patience := r.patience
		if door == doorHub {
			patience *= 5 // the hub's own limit is to end the call first
		}
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		// Counted from when the server has the call, however long that took.
		go func() {
			select {
			case <-srv.received:
			case <-ctx.Done():
				return
			}
			select {
			case <-time.After(patience):
				cancel()
			case <-ctx.Done():
			}
		}()
	}

	var saw string
	if r.when == "queued" {
		if r.change == "" {
			change = func() {}
		}
		saw = queued(ctx, t, c, srv, id, r, change)
	} else {
		saw = c.call(ctx, id, r.args, r.wrongTier)
	}
	arrived := srv.arrived()
	policy := c.asked(t)
	if d, ok := c.(*hubDoor); ok {
		line := r.line
		if r.hubLine != "" {
			line = r.hubLine
		}
		assert.Equal(t, line, d.line(), "the record the program gets")
	}
	if d, ok := c.(*daemonDoor); ok {
		line := r.line
		if door == doorPassthrough && r.passLine != "" {
			line = r.passLine
		}
		if door == doorHTTP && r.httpLine != "" {
			line = r.httpLine
		}
		assert.Equal(t, line, d.line(), "the log line")
		if door == doorMeta && r.reason != "" {
			assert.Equal(t, r.reason, d.last()["reason"])
		}
		if door == doorPassthrough && r.passReason != "" {
			assert.Equal(t, r.passReason, d.last()["reason"])
		}
	}
	if d, ok := c.(*daemonDoor); ok && door == doorHTTP {
		assert.Equal(t, r.httpStatus, d.status, "the HTTP API's status")
	}
	if r.gets != nil {
		assert.Equal(t, r.gets[door], arrived, "the arguments at the server")
	}
	got := fmt.Sprintf("%d %s %s", srv.sent.Load(), saw, policy)
	if r.tool == "veiled" {
		// The read makes sure the list has been read from the server.
		require.Equal(t, "ok", c.call(ctx, name+"__read", r.args, false))
		listed := c.lists(t)
		assert.Contains(t, listed, "read")
		assert.NotContains(t, listed, "veiled")
	}
	return got
}

// queued makes the call while another holds the server's only slot, does change
// once this one waits for that slot, and then frees it.
func queued(ctx context.Context, t *testing.T, c caller, srv *server, id string, r row, change func()) string {
	t.Helper()
	first, second := make(chan string, 1), make(chan string, 1)
	go func() { first <- c.call(ctx, "s__slow", `{}`, false) }()
	select {
	case <-srv.holding:
	case saw := <-first:
		t.Fatalf("the call that was to hold the slot ended: %s", saw)
	}
	go func() { second <- c.call(ctx, id, r.args, r.wrongTier) }()

	// The stack is the one place that shows a call which waits for a slot.
	var saw string
	ended, stacks := false, make([]byte, 4<<20)
	require.Eventually(t, func() bool {
		select {
		case saw = <-second:
			ended = true
			return true
		default:
		}
		for stack := range bytes.SplitSeq(stacks[:runtime.Stack(stacks, true)], []byte("\n\n")) {
			if bytes.Contains(stack, []byte("(*Upstream).acquireSlot(")) && bytes.Contains(stack, []byte("(*Upstream).startCall(")) {
				return true
			}
		}
		return false
	}, 30*time.Second, 5*time.Millisecond, "no call waits for a slot: were acquireSlot and startCall renamed?")
	if ended {
		assert.Zero(t, srv.sent.Load(), "a call was sent past the slot that another one held")
	} else {
		change()
	}
	close(srv.release)
	assert.Equal(t, "ok", <-first)
	if !ended {
		saw = <-second
	}
	return saw
}

// A question the server asks during a call leaves a line, and so does the
// answer that goes back; the server has had the call both times.
func TestDoorsQuestionMidCall(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, last string
		fault      fault
	}{
		{name: "answered", last: "ok sent"},
		{name: "the server fails afterwards", last: "failed sent", fault: fault{invalid: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := startServer(t, true, false, false)
			srv.fault.Store(&tc.fault)
			d := daemonCaller(t, doorMeta, srv.url, row{legacy: true, answer: "accept"}).(*daemonDoor)
			_, err := d.session.CallTool(t.Context(), &mcp.CallToolParams{Name: "call_read",
				Arguments: map[string]any{"id": "s__ask"}})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return len(d.log.calls()) == 2 }, 10*time.Second, 5*time.Millisecond)
			first := d.log.calls()[0]
			assert.Equal(t, "asked sent", summary(first))
			assert.Equal(t, "the server asks a question", first["reason"])
			assert.Equal(t, tc.last, d.line())
		})
	}
}

// caller is one door.
type caller interface {
	call(ctx context.Context, id, args string, wrongTier bool) (saw string)
	// asked is the tier and answer of the policy for the last call.
	asked(t *testing.T) string
	// whileAsked sets what happens while the person is asked, before the answer.
	whileAsked(func())
	// hide changes the server's settings so that they hide tool.
	hide(t *testing.T, tool string)
	awaitChange(t *testing.T, id, change string)
	// age makes the door's lists older than it goes by.
	age()
	forget()
	// lists is every tool the door names to its caller.
	lists(t *testing.T) string
}

// class names what a sentence of the hub or the daemon says.
func class(text string) string {
	low := strings.ToLower(text)
	for _, c := range []struct{ has, class string }{
		{"is classified as", "wrong_tier"},
		{"is hidden", "hidden"},
		{"confirmation", "needs_approval"},
		{"denied by policy", "refused"},
		{"invalid params", "invalid_args"},
		{"must be a json object", "invalid_args"},
		{"cannot be approved", "invalid_args"},
		{"insufficient_scope", "sign_in"},
		{"authentication required", "sign_in"},
		{"forbidden", "forbidden"},
		{"refused the call", "forbidden"},
		{"over the limit", "too_large"},
		{"session", "session_lost"},
		{"failed to connect", "unreachable"},
		{"not found", "unknown"},
		{"unknown tool", "unknown"},
		{"not available", "unknown"},
	} {
		if strings.Contains(low, c.has) {
			return c.class
		}
	}
	return "failed"
}

type hubDoor struct {
	h   *hub.Hub
	set hub.Server
	mu  sync.Mutex
	// answers holds what the policy was asked, in order.
	answers []string
	records []hub.CallRecord
	approve bool // the person agrees when asked
	during  func()
}

func hubCaller(t *testing.T, url string, r row) caller {
	t.Helper()
	d := &hubDoor{approve: r.answer == "accept"}
	limits := hub.Limits{Inflight: 1}
	if r.old {
		limits.Fresh = time.Nanosecond // the hub takes no clock, so every list is old
	}
	if r.patience > 0 {
		limits.Call = 3 * time.Second // long enough for a busy machine to send the call
	}
	h, err := hub.New(hub.Options{Name: "doors", Version: "1", Limits: limits,
		Observe: func(_ context.Context, c hub.CallRecord) {
			d.mu.Lock()
			defer d.mu.Unlock()
			if c.Tool != "slow" {
				d.records = append(d.records, c)
			}
		},
		Policy: func(_ context.Context, c hub.PolicyCall) hub.Verdict {
			v, word := hub.Verdict{Action: hub.Ask}, "ask"
			switch {
			case strings.HasSuffix(c.Tool.ID, "__banned"):
				v, word = hub.Verdict{Action: hub.Refuse, Reason: "denied by policy"}, "deny"
			case c.Tool.Tier == hub.TierRead:
				v, word = hub.Verdict{Action: hub.Allow}, "allow"
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			d.answers = append(d.answers, string(c.Tool.Tier)+":"+word)
			return v
		}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = h.Close(context.Background()) })
	d.set = hub.Server{Name: "s", URL: url, TrustAnnotations: true, HideTools: []string{"veiled"}}
	if r.fault.token {
		d.set.Tokens = &rotating{}
	}
	if r.server != "hidden" {
		require.NoError(t, h.SetServers([]hub.Server{d.set}))
	}
	d.h = h
	return d
}

// rotating is a token source that has another token once the first is refused.
type rotating struct{ refused atomic.Bool }

func (s *rotating) Token(context.Context) (string, error) {
	if s.refused.Load() {
		return "new", nil
	}
	return oldToken, nil
}

func (s *rotating) Rejected(context.Context, string, hub.Rejection) error {
	s.refused.Store(true)
	return nil
}

func (d *hubDoor) whileAsked(during func()) { d.during = during }

func (d *hubDoor) hide(t *testing.T, tool string) {
	t.Helper()
	set := d.set
	set.HideTools = append(slices.Clone(set.HideTools), tool)
	require.NoError(t, d.h.SetServers([]hub.Server{set}))
}

func (d *hubDoor) recordedSent() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.records) > 0 && d.records[len(d.records)-1].Sent
}

// line is the last record, in the words of the daemon's log line.
func (d *hubDoor) line() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.records) == 0 {
		return "no record"
	}
	last := d.records[len(d.records)-1]
	words := []string{string(last.Outcome)}
	if last.Cause != "" {
		words = append(words, string(last.Cause))
	}
	// A status that says success is not why the call failed, and it is in the
	// record or not by timing.
	if last.HTTPStatus >= http.StatusMultipleChoices {
		words = append(words, strconv.Itoa(last.HTTPStatus))
	}
	if last.Sent {
		words = append(words, "sent")
	}
	return strings.Join(words, " ")
}

func (d *hubDoor) call(ctx context.Context, id, args string, _ bool) string {
	req := hub.CallRequest{ID: id, Args: json.RawMessage(args)}
	res, err := d.h.Call(ctx, req)
	if approval := (*hub.ApprovalError)(nil); d.approve && errors.As(err, &approval) {
		if d.during != nil {
			d.during()
		}
		req.Approval = approval.State
		res, err = d.h.Call(ctx, req)
	}
	if err == nil {
		saw := said(res.Result)
		if len(res.Unlisted) > 0 {
			saw += "+note"
		}
		return saw
	}
	var (
		refused *hub.RefusedError
		ask     *hub.ApprovalError
		callErr *hub.CallError
		server  *hub.ServerError
	)
	sent := errors.As(err, &callErr) && callErr.Sent
	// A program reads the error to know whether it may call again.
	if callErr != nil && id != "s__slow" && callErr.Sent != d.recordedSent() {
		return "the error and the record differ on whether it was sent"
	}
	switch {
	case errors.As(err, &ask):
		return "needs_approval"
	case errors.As(err, &refused):
		return "refused"
	case errors.Is(err, hub.ErrHiddenTool):
		return "hidden"
	case errors.Is(err, hub.ErrToolChanged):
		return "changed"
	case errors.Is(err, hub.ErrNeedsInput):
		return "needs_input"
	case errors.Is(err, hub.ErrUnknownTool):
		return "unknown"
	case errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil:
		return "timeout"
	case ctx.Err() != nil:
		return "caller_gave_up"
	case errors.Is(err, hub.ErrSignInRequired):
		return "sign_in"
	case errors.Is(err, hub.ErrTooLarge):
		return "too_large"
	case errors.Is(err, hub.ErrInvalidArgs):
		return "invalid_args"
	case errors.As(err, &server) && server.Cause == hub.CauseForbidden:
		return "forbidden"
	case !sent && errors.Is(err, hub.ErrUnavailable):
		return "unreachable"
	default:
		return "failed"
	}
}

func (d *hubDoor) asked(*testing.T) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.answers) == 0 {
		return "-"
	}
	return d.answers[len(d.answers)-1]
}

func (d *hubDoor) lists(t *testing.T) string {
	t.Helper()
	listed, err := d.h.List(t.Context(), hub.ListRequest{})
	require.NoError(t, err)
	raw, err := json.Marshal(listed)
	require.NoError(t, err)
	return string(raw)
}

func (d *hubDoor) forget() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.answers, d.records = nil, nil
}

// age waits for the clock to move, which makes a list a nanosecond old.
func (d *hubDoor) age() {
	for start := time.Now().Round(0); !time.Now().Round(0).After(start.Add(time.Nanosecond)); {
		runtime.Gosched()
	}
}

func (d *hubDoor) awaitChange(t *testing.T, id, change string) {
	t.Helper()
	// assert, not require: this also runs on the goroutine that asks the person.
	assert.Eventually(t, func() bool {
		tool, err := d.h.Tool(t.Context(), id)
		if change == "removed" {
			return errors.Is(err, hub.ErrUnknownTool)
		}
		return err == nil && tool.Tier == hub.TierDestructive
	}, 10*time.Second, 10*time.Millisecond, "the door has not seen the change")
}

// said is the class of an answer that came as a result.
func said(res *mcp.CallToolResult) string {
	var all strings.Builder
	for _, c := range res.Content {
		all.WriteString(textOf(c))
	}
	text := all.String()
	if !res.IsError {
		if len(text) > 100 && len(text) < 100<<10 {
			return "ok+cut"
		}
		return "ok"
	}
	if strings.Contains(text, "boom") {
		return "tool_error"
	}
	return class(text)
}

type daemonDoor struct {
	door    string
	client  *daemon.Client
	session *mcp.ClientSession
	log     *lines
	meta    mcp.Meta // of every MCP call
	seen    int      // lines before the last call
	status  string   // of the last HTTP call that failed
	during  func()   // while the person is asked
	cfg     *config.Config
	path    string // of the config file
	first   string // why the first of two lines asked
	mu      sync.Mutex
	calls   int
	later   atomic.Int64 // how far the daemon's clock is ahead
	perCall int          // lines a call leaves: two where the client is asked and answers
}

func daemonCaller(t *testing.T, door, url string, r row) caller {
	t.Helper()
	dir := testutil.ShortTempDir(t, "doors-*")
	cfg := config.Default()
	cfg.Policy.DefaultWrite, cfg.Policy.DefaultDestructive = "ask", "ask"
	cfg.Policy.Tools = map[string]string{"s__banned": "deny"}
	server := config.ServerConfig{Transport: config.TransportHTTP, URL: url, MaxInflight: 1,
		HideTools: []string{"veiled"}}
	if r.fault.token {
		server.Auth, server.AuthEnv = config.AuthBearer, "DOORS_TOKEN"
	}
	if r.legacy || r.scoped {
		server.Scope = config.ScopeSession
	}
	if r.server == "hidden" {
		server.Profiles = []string{"another"}
	}
	cfg.Servers["s"] = server
	path := filepath.Join(dir, "config.toml")
	require.NoError(t, config.Save(path, cfg))

	d := &daemonDoor{door: door, log: &lines{}, perCall: 1, cfg: cfg, path: path,
		first: "the policy asks for approval"}
	if r.question {
		d.first = "the server asks a question"
	}
	if r.badLevel {
		d.meta = mcp.Meta{"io.modelcontextprotocol/logLevel": "loud"}
	}
	dm, err := daemon.New(daemon.Options{
		Version: "1", RuntimeDir: dir, ConfigPath: path,
		CacheDir: filepath.Join(dir, "cache"), AuthDir: filepath.Join(dir, "auth"),
		TrustPath: config.TrustedPath(dir),
		Logger:    slog.New(slog.NewJSONHandler(d.log, nil)),
		PoolOpts: pool.Options{Now: func() time.Time { return time.Now().Add(time.Duration(d.later.Load())) },
			EnvLookup: func(string) (string, bool) { return oldToken, true }},
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- dm.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(20 * time.Second):
			t.Error("the daemon did not stop")
		}
	})
	select {
	case <-dm.Ready():
	case err := <-done:
		t.Fatalf("the daemon ended: %v", err)
	}
	d.client = daemon.NewClient(config.SocketPath(dir))
	if door != doorHTTP {
		conn, err := daemon.DialMCP(t.Context(), daemon.DialMCPOptions{SocketPath: config.SocketPath(dir), Mode: door})
		require.NoError(t, err)
		var opts *mcp.ClientOptions
		if r.answer != "" {
			opts = &mcp.ClientOptions{ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
				if d.during != nil {
					d.during()
				}
				return &mcp.ElicitResult{Action: r.answer, Content: map[string]any{"confirm": r.answer == "accept"}}, nil
			}}
			if (door == doorMeta || door == doorPassthrough) && !r.unasked {
				d.perCall = 2
			}
		}
		client := mcp.NewClient(&mcp.Implementation{Name: "doors", Version: "1"}, opts)
		d.session, err = client.Connect(t.Context(), &mcp.IOTransport{Reader: io.NopCloser(conn), Writer: conn}, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = d.session.Close() })
	}
	return d
}

func (d *daemonDoor) call(ctx context.Context, id, args string, wrongTier bool) string {
	if id != "s__slow" {
		d.mu.Lock()
		d.calls++
		d.mu.Unlock()
	}
	gaveUp := func(err error) string {
		if ctx.Err() != nil {
			return "caller_gave_up"
		}
		return class(err.Error())
	}
	switch d.door {
	case doorHTTP:
		req := daemon.ToolCallRequest{ID: id, Args: json.RawMessage(args)}
		if wrongTier {
			req.Tier = "write"
		}
		res, err := d.client.CallTool(ctx, req)
		if id != "s__slow" {
			d.status = ""
			if api := (*daemon.APIError)(nil); errors.As(err, &api) {
				d.status = strings.TrimSpace(strconv.Itoa(api.StatusCode) + " " + api.Code)
			}
		}
		if err != nil {
			return gaveUp(err)
		}
		content, _ := json.Marshal(res.Content)
		saw := "ok"
		switch {
		case res.IsError && bytes.Contains(content, []byte("boom")):
			return "tool_error"
		case res.IsError:
			return class(string(content))
		case res.ResultID != "":
			saw += "+cut"
		}
		if res.ArgumentNote != "" {
			saw += "+note"
		}
		return saw
	case doorMeta:
		verb := "call_read"
		if wrongTier {
			verb = "call_write"
		}
		if strings.HasSuffix(id, "__write") {
			verb = "call_write"
		}
		if strings.HasSuffix(id, "__erase") {
			verb = "call_destructive"
		}
		res, err := d.session.CallTool(ctx, &mcp.CallToolParams{Name: verb, Meta: d.meta,
			Arguments: map[string]any{"id": id, "args": json.RawMessage(args)}})
		if err != nil && ctx.Err() != nil {
			return "caller_gave_up"
		}
		if err != nil {
			return "protocol:" + class(err.Error())
		}
		saw := said(res)
		if strings.HasPrefix(saw, "ok") && len(res.Content) > 1 && strings.Contains(textOf(res.Content[len(res.Content)-1]), "extra") {
			saw = "ok+note"
		}
		return saw
	default:
		res, err := d.session.CallTool(ctx, &mcp.CallToolParams{Name: id, Meta: d.meta, Arguments: json.RawMessage(args)})
		switch {
		case err != nil && ctx.Err() != nil:
			return "caller_gave_up"
		case isInvalidParams(err) && !strings.Contains(err.Error(), "unknown tool"):
			return "protocol:invalid_args"
		case err != nil && class(err.Error()) == "unknown":
			return "unknown"
		case err != nil:
			return "protocol:" + class(err.Error())
		}
		return said(res)
	}
}

func isInvalidParams(err error) bool {
	var rpc *jsonrpc.Error
	return errors.As(err, &rpc) && rpc.Code == jsonrpc.CodeInvalidParams
}

func textOf(c mcp.Content) string {
	if t, ok := c.(*mcp.TextContent); ok {
		return t.Text
	}
	return ""
}

func (d *daemonDoor) lists(t *testing.T) string {
	t.Helper()
	var listed []any
	if d.door == doorHTTP {
		found, err := d.client.DiscoverTools(t.Context(), daemon.DiscoverRequest{Query: "answers"})
		require.NoError(t, err)
		listed = append(listed, found)
	} else {
		tools, err := d.session.ListTools(t.Context(), nil)
		require.NoError(t, err)
		listed = append(listed, tools)
	}
	if d.door == doorMeta {
		found, err := d.session.CallTool(t.Context(), &mcp.CallToolParams{Name: "discover_tools",
			Arguments: map[string]any{"query": "answers"}})
		require.NoError(t, err)
		listed = append(listed, found)
	}
	raw, err := json.Marshal(listed)
	require.NoError(t, err)
	return string(raw)
}

func (d *daemonDoor) age() { d.later.Add(int64(pool.DefaultFresh + time.Minute)) }

func (d *daemonDoor) forget() {
	d.seen = len(d.log.calls())
	d.calls = 0
}

func (d *daemonDoor) last() map[string]any {
	calls := d.log.calls()
	return calls[len(calls)-1]
}

// line sums up the last log line.
func (d *daemonDoor) line() string {
	return summary(d.last())
}

func summary(last map[string]any) string {
	words := []string{fmt.Sprint(last["outcome"])}
	for _, key := range []string{"cause", "http_status"} {
		if last[key] != nil {
			words = append(words, fmt.Sprint(last[key]))
		}
	}
	if last["sent"] == true {
		words = append(words, "sent")
	}
	return strings.Join(words, " ")
}

// asked reads the call's log line, which there is exactly one of for each call.
func (d *daemonDoor) asked(t *testing.T) string {
	t.Helper()
	want := d.calls * d.perCall
	require.Eventually(t, func() bool { return len(d.log.calls())-d.seen >= want }, 10*time.Second, 5*time.Millisecond)
	got := d.log.calls()[d.seen:]
	require.Len(t, got, want, "one line for each call")
	if d.perCall == 2 {
		assert.Equal(t, "asked", got[0]["outcome"])
		assert.Equal(t, d.first, got[0]["reason"])
	}
	for _, line := range got {
		raw, err := json.Marshal(line)
		require.NoError(t, err)
		assert.NotContains(t, string(raw), secret)
		assert.NotContains(t, string(raw), "127.0.0.1")
		for _, key := range []string{"door", "server", "tool", "outcome", "sent", "duration_ms", "args_bytes", "result_bytes"} {
			assert.Contains(t, line, key)
		}
		assert.Equal(t, d.door, line["door"])
		if line["outcome"] == "refused" {
			assert.NotEmpty(t, line["reason"], "why it was refused")
			if line["policy"] != nil {
				assert.NotEmpty(t, line["rule"], "what refused it")
			}
		}
	}
	last := got[len(got)-1]
	if last["policy"] == nil {
		return "-"
	}
	return fmt.Sprintf("%v:%v", last["tier"], last["policy"])
}

func (d *daemonDoor) whileAsked(during func()) { d.during = during }

func (d *daemonDoor) hide(t *testing.T, tool string) {
	t.Helper()
	server := d.cfg.Servers["s"]
	server.HideTools = append(slices.Clone(server.HideTools), tool)
	d.cfg.Servers["s"] = server
	require.NoError(t, config.Save(d.path, d.cfg))
	_, err := d.client.Reload(t.Context())
	require.NoError(t, err)
}

// awaitChange waits until the door goes by the new definition. The server's
// notice takes a moment to reach the daemon. A passthrough session holds its own
// list, which can be behind the one discovery answers from.
func (d *daemonDoor) awaitChange(t *testing.T, id, change string) {
	t.Helper()
	// assert, not require: this also runs on the goroutine that asks the person.
	assert.Eventually(t, func() bool {
		if d.door == doorPassthrough {
			listed, err := d.session.ListTools(t.Context(), nil)
			if err != nil {
				return false
			}
			i := slices.IndexFunc(listed.Tools, func(tool *mcp.Tool) bool { return tool.Name == id })
			if change == "removed" {
				return i < 0
			}
			return i >= 0 && listed.Tools[i].Annotations != nil &&
				listed.Tools[i].Annotations.DestructiveHint != nil && *listed.Tools[i].Annotations.DestructiveHint
		}
		found, err := d.client.DiscoverTools(t.Context(), daemon.DiscoverRequest{IDs: []string{id}})
		if change == "removed" {
			return err == nil && len(found.Tools) == 0
		}
		return err == nil && len(found.Tools) == 1 && string(found.Tools[0].Tier) == string(hub.TierDestructive)
	}, 10*time.Second, 10*time.Millisecond, "the door has not seen the change")
}

// lines keeps what the daemon logs.
type lines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lines) calls() []map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, raw := range bytes.Split(l.buf.Bytes(), []byte("\n")) {
		var line map[string]any
		if json.Unmarshal(raw, &line) == nil && line["msg"] == "tool call" && line["tool"] != "slow" {
			out = append(out, line)
		}
	}
	return out
}

// fault is what a tools/call meets.
type fault struct {
	status    int
	scope     bool // the 403 is for insufficient_scope
	once      bool // only the first call meets the status
	hang      bool
	invalid   bool // JSON-RPC invalid params
	toolError bool
	size      int  // of the answer
	die       bool // the connection closes after the server has read the call
	token     bool // the first token is refused (401); the server takes another
}

// oldToken is the token every door has at first.
const oldToken = "old-token"

// server is a real MCP server over HTTP.
type server struct {
	url      string
	older    bool // answers no server/discover, as before protocol 2026-07-28
	mcp      *mcp.Server
	fault    atomic.Pointer[fault]
	noList   atomic.Bool  // tools/list meets 502
	down     atomic.Int32 // the status every request but tools/call meets
	sent     atomic.Int32
	args     atomic.Pointer[string] // of the last call to arrive
	received chan struct{}
	// A call to the tool slow is held until release is closed.
	holding, release, done chan struct{}
}

// forget drops what the server saw of the calls so far.
func (s *server) forget() {
	s.sent.Store(0)
	s.args.Store(nil)
	for len(s.received) > 0 {
		<-s.received
	}
}

func (s *server) arrived() string {
	if args := s.args.Load(); args != nil {
		return *args
	}
	return ""
}

func (s *server) add(name string, annotations *mcp.ToolAnnotations) {
	s.mcp.AddTool(&mcp.Tool{Name: name, Description: "answers", Annotations: annotations,
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": "integer"}}}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			f := s.fault.Load()
			switch {
			case f != nil && f.invalid:
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "n is odd"}
			case f != nil && f.toolError:
				return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "boom"}}}, nil
			case f != nil && f.size > 0:
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("x", f.size)}}}, nil
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
}

// destroy makes name a destructive tool, and says so to whoever listens.
func (s *server) destroy(name string) {
	yes := true
	s.add(name, &mcp.ToolAnnotations{DestructiveHint: &yes})
}

// startServer starts it; a stateless one speaks protocol 2026-07-28.
func startServer(t *testing.T, older, stateless, silent bool) *server {
	t.Helper()
	var opts *mcp.ServerOptions
	if silent {
		opts = &mcp.ServerOptions{Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{ListChanged: false}}}
	}
	s := &server{older: older, mcp: mcp.NewServer(&mcp.Implementation{Name: "s", Version: "1"}, opts),
		received: make(chan struct{}, 8), holding: make(chan struct{}, 8), release: make(chan struct{}),
		done: make(chan struct{})}
	// ask puts a question to its caller before it answers.
	s.mcp.AddTool(&mcp.Tool{Name: "ask", Description: "asks", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object"}},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if _, err := req.Session.Elicit(ctx, &mcp.ElicitParams{Message: "go on?"}); err != nil {
				return nil, err
			}
			if f := s.fault.Load(); f != nil && f.invalid {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "n is odd"}
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
	// badurl answers with a question that points nowhere.
	s.mcp.AddTool(&mcp.Tool{Name: "badurl", Description: "asks badly", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{
				"q": &mcp.ElicitParams{Mode: "url", Message: "go on?", URL: "nowhere", ElicitationID: "1"},
			}}, nil
		})
	for _, name := range []string{"read", "banned", "veiled", "slow"} {
		s.add(name, &mcp.ToolAnnotations{ReadOnlyHint: true})
	}
	no, yes := false, true
	s.add("write", &mcp.ToolAnnotations{DestructiveHint: &no})
	s.add("erase", &mcp.ToolAnnotations{DestructiveHint: &yes})
	// shape takes an object.
	s.mcp.AddTool(&mcp.Tool{Name: "shape", Description: "answers", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object", "properties": map[string]any{"o": map[string]any{"type": "object"}}}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
	// confirm asks a question first, and answers when the call comes with the reply.
	s.mcp.AddTool(&mcp.Tool{Name: "confirm", Description: "asks first", Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{"type": "object"}},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if len(req.Params.InputResponses) == 0 {
				return &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{"q": &mcp.ElicitParams{Message: "go on?"}}}, nil
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
	inner := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s.mcp },
		&mcp.StreamableHTTPOptions{Stateless: stateless})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body []byte
		if r.Method == http.MethodPost {
			body, _ = io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		if s.older && bytes.Contains(body, []byte(`"method":"server/discover"`)) {
			var rpc struct{ ID json.RawMessage }
			_ = json.Unmarshal(body, &rpc)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"no such method"}}`, rpc.ID)
			return
		}
		// A call gets past, to be counted: a door should have none to make.
		if status := int(s.down.Load()); status != 0 && !bytes.Contains(body, []byte(`"method":"tools/call"`)) {
			w.WriteHeader(status)
			return
		}
		if s.noList.Load() && bytes.Contains(body, []byte(`"method":"tools/list"`)) {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if !bytes.Contains(body, []byte(`"method":"tools/call"`)) {
			inner.ServeHTTP(w, r)
			return
		}
		var call struct {
			Params struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			} `json:"params"`
		}
		_ = json.Unmarshal(body, &call)
		if call.Params.Name == "slow" {
			s.holding <- struct{}{}
			select {
			case <-s.release:
			case <-s.done:
			}
			inner.ServeHTTP(w, r)
			return
		}
		n := s.sent.Add(1)
		args := string(call.Params.Arguments)
		s.args.Store(&args)
		s.received <- struct{}{}
		f := s.fault.Load()
		switch {
		case f != nil && f.token && r.Header.Get("Authorization") == "Bearer "+oldToken:
			w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			w.WriteHeader(http.StatusUnauthorized)
		case f != nil && f.die:
			if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
				_ = conn.Close()
			}
		case f != nil && f.hang:
			select {
			case <-r.Context().Done():
			case <-s.done:
			}
		case f != nil && f.status != 0 && (!f.once || n == 1):
			if f.scope {
				w.Header().Set("WWW-Authenticate", `Bearer error="insufficient_scope"`)
			}
			if f.status == http.StatusTooManyRequests {
				w.Header().Set("Retry-After", "1")
			}
			w.WriteHeader(f.status)
		default:
			inner.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(func() {
		close(s.done)
		ts.CloseClientConnections()
		ts.Close()
	})
	s.url = ts.URL
	return s
}
