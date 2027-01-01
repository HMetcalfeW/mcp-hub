package pool

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const (
	sessionCheckID      = "session-check" // go-sdk numbers its own requests
	sessionCheckTimeout = 5 * time.Second
)

// forgotSession reports that resp, a 400 to req, comes of a session the server
// no longer has. Some servers say that with an error whose id is no request's,
// and go-sdk keeps the connection then. A live session may get the same answer
// to one bad request, so a ping decides: only where that is refused the same way
// is the session gone.
func (rt *observingRoundTripper) forgotSession(req *http.Request, resp *http.Response) bool {
	if req.Header.Get(mcpSessionIDHeader) == "" {
		return false
	}
	call, ok := sentCall(req)
	if !ok || !answersAnotherID(resp, call.ID) {
		return false
	}
	// Not req's context, which records what the call itself met.
	ctx, cancel := context.WithTimeout(context.Background(), sessionCheckTimeout)
	defer cancel()
	defer context.AfterFunc(req.Context(), cancel)()
	//nolint:gosec // G704: the URL is the one the refused request went to
	ping, err := http.NewRequestWithContext(ctx, http.MethodPost, req.URL.String(),
		strings.NewReader(`{"jsonrpc":"2.0","id":"`+sessionCheckID+`","method":"ping"}`))
	if err != nil {
		return false
	}
	ping.Header = req.Header.Clone()
	answer, err := rt.base.RoundTrip(ping)
	if err != nil {
		return false
	}
	// Not drained: a server may leave a stream it answers on open.
	defer func() { _ = answer.Body.Close() }()
	id, _ := jsonrpc.MakeID(sessionCheckID)
	return answer.StatusCode == http.StatusBadRequest && answersAnotherID(answer, id)
}

// sentCall is the request that expects an answer which req carries, if any.
func sentCall(req *http.Request) (*jsonrpc.Request, bool) {
	if req.GetBody == nil {
		return nil, false
	}
	body, err := req.GetBody()
	if err != nil {
		return nil, false
	}
	defer func() { _ = body.Close() }()
	raw, err := io.ReadAll(body)
	if err != nil {
		return nil, false
	}
	msg, err := jsonrpc.DecodeMessage(raw)
	call, ok := msg.(*jsonrpc.Request)
	return call, err == nil && ok && call.IsCall()
}

// answersAnotherID reports that the body of resp is a JSON-RPC error with an id
// other than id. One with no id, or a null one, is not: go-sdk ends the
// connection over it. The body can still be read.
func answersAnotherID(resp *http.Response, id jsonrpc.ID) bool {
	head, err := io.ReadAll(io.LimitReader(resp.Body, netutil.DefaultMaxDrainBytes))
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(head), resp.Body), resp.Body}
	if err != nil {
		return false
	}
	msg, err := jsonrpc.DecodeMessage(head)
	answer, ok := msg.(*jsonrpc.Response)
	return err == nil && ok && answer.Error != nil && answer.ID != id
}
