package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/oauth2"

	"github.com/HMetcalfeW/mcp-hub/internal/netutil"
)

const maxTokenAnswerBytes = 1 << 20

// requestRefresh spends cred's refresh token and returns the credential that the
// answer makes. The request is read to its answer even when ctx has ended: the
// client's timeout bounds it.
func requestRefresh(ctx context.Context, client *http.Client, cred Credential) (Credential, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultRefreshTimeout)
	defer cancel()

	withResource := refreshHTTPClient(client, cred.Resource)
	once := *withResource
	base := once.Transport
	if isNilRoundTripper(base) {
		base = http.DefaultTransport
	}
	once.Transport = &spendOnceRoundTripper{base: base}
	ctx = context.WithValue(ctx, oauth2.HTTPClient, &once)

	style := cred.AuthStyle
	if style == oauth2.AuthStyleAutoDetect && cred.ClientSecret == "" {
		// A public client has one way to say who it is. Detecting it would take
		// a second request, and the first may have spent the token.
		style = oauth2.AuthStyleInParams
	}
	config := &oauth2.Config{
		ClientID:     cred.ClientID,
		ClientSecret: cred.ClientSecret,
		Endpoint:     oauth2.Endpoint{TokenURL: cred.TokenURL, AuthStyle: style},
		Scopes:       slices.Clone(cred.Scopes),
	}
	tok, err := config.TokenSource(ctx, &oauth2.Token{RefreshToken: cred.RefreshToken}).Token()
	if err != nil {
		return Credential{}, err
	}

	next := cred.clone()
	next.AccessToken, next.TokenType, next.Expiry = tok.AccessToken, tok.TokenType, tok.Expiry
	if tok.RefreshToken != "" {
		next.RefreshToken = tok.RefreshToken
	}
	return next, nil
}

// spendOnceRoundTripper answers a second attempt with the first answer unless
// that one says the request was turned down. With an unknown AuthStyle, x/oauth2
// tries again after any failure, and a server that did not answer, or failed,
// may already have taken the token. A server that turned the request down has
// not: it may only want the client identified the other way. A
// redirect that the client follows is part of the attempt, not another one.
type spendOnceRoundTripper struct {
	secretive
	base http.RoundTripper
	sent bool
	resp *http.Response
	body []byte
	err  error
}

func (rt *spendOnceRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if rt.sent && req.Response == nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return rt.answer()
	}
	resp, err := rt.base.RoundTrip(req)
	if err != nil {
		rt.sent, rt.err = true, err
		return nil, err
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenAnswerBytes))
	_ = resp.Body.Close()
	if err != nil {
		rt.sent, rt.err = true, err
		return nil, err
	}
	rt.resp, rt.body = resp, body
	rt.sent = !turnedDown(resp.StatusCode, body)
	return rt.answer()
}

func turnedDown(status int, body []byte) bool {
	if status >= http.StatusOK && status < http.StatusMultipleChoices {
		var answer struct {
			Error       string `json:"error"`
			AccessToken string `json:"access_token"`
		}
		return json.Unmarshal(body, &answer) == nil && answer.Error != "" && answer.AccessToken == ""
	}
	return status >= http.StatusBadRequest && status < http.StatusInternalServerError &&
		status != http.StatusTooManyRequests
}

func (rt *spendOnceRoundTripper) answer() (*http.Response, error) {
	if rt.err != nil {
		return nil, rt.err
	}
	resp := *rt.resp
	resp.Body = io.NopCloser(bytes.NewReader(rt.body))
	return &resp, nil
}

type refreshFailureKind int

const (
	refreshUnavailable refreshFailureKind = iota // try again later
	refreshRejected                              // a person has to act; the credential stays
	refreshEnded                                 // the credential is no longer good
)

type refreshFailure struct {
	kind   refreshFailureKind
	reason string // holds no secret and nothing the server wrote
}

// oauthErrorCodes are the codes that may be repeated to a person. A server can
// put anything in the field.
var oauthErrorCodes = []string{
	"access_denied", "invalid_client", "invalid_grant", "invalid_request", "invalid_scope",
	"invalid_target", "server_error", "temporarily_unavailable", "unauthorized_client",
	"unsupported_grant_type",
}

func classifyRefresh(err error, cred Credential) refreshFailure {
	var answered *oauth2.RetrieveError
	if errors.As(err, &answered) {
		status := 0
		if answered.Response != nil {
			status = answered.Response.StatusCode
		}
		code := "HTTP " + strconv.Itoa(status)
		if slices.Contains(oauthErrorCodes, answered.ErrorCode) {
			code = answered.ErrorCode
		}
		reason := "token refresh failed (" + code + ")"
		switch {
		case status == http.StatusTooManyRequests || status >= http.StatusInternalServerError:
			return refreshFailure{refreshUnavailable, "token endpoint answered HTTP " + strconv.Itoa(status)}
		case answered.ErrorCode == "invalid_grant":
			return refreshFailure{refreshEnded, reason}
		}
		return refreshFailure{refreshRejected, reason}
	}
	var sent *url.Error
	if errors.As(err, &sent) {
		return refreshFailure{refreshUnavailable, "no answer from the token endpoint: " + scrubSecrets(netutil.QuoteText(sent.Err.Error()), cred)}
	}
	return refreshFailure{refreshUnavailable, "the token endpoint's answer could not be read"}
}

func refreshHTTPClient(base *http.Client, resource string) *http.Client {
	res := strings.TrimSpace(resource)
	if res == "" {
		return base
	}
	var cp http.Client
	if base != nil {
		cp = *base
	}
	baseRT := cp.Transport
	if isNilRoundTripper(baseRT) {
		baseRT = http.DefaultTransport
	}
	cp.Transport = &refreshResourceRoundTripper{
		base:     baseRT,
		resource: res,
	}
	return &cp
}

// refreshResourceRoundTripper injects RFC 8707's resource parameter into
// x/oauth2 refresh_token POST bodies because golang.org/x/oauth2 exposes no
// AuthCodeOption hook for refresh requests.
type refreshResourceRoundTripper struct {
	base     http.RoundTripper
	resource string
}

func (rt *refreshResourceRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	base := rt.base
	if isNilRoundTripper(base) {
		base = http.DefaultTransport
	}
	if req == nil || req.Method != http.MethodPost || req.Body == nil || rt.resource == "" {
		return base.RoundTrip(req)
	}
	mediaType, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/x-www-form-urlencoded" {
		return base.RoundTrip(req)
	}

	body, readErr := io.ReadAll(io.LimitReader(req.Body, maxRefreshFormBytes+1))
	_ = req.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	if int64(len(body)) > maxRefreshFormBytes {
		return nil, fmt.Errorf("refresh form body exceeds %d bytes", maxRefreshFormBytes)
	}

	outBody := body
	if vals, parseErr := url.ParseQuery(string(body)); parseErr == nil &&
		vals.Get("grant_type") == "refresh_token" &&
		vals.Get("resource") == "" {
		vals.Set("resource", rt.resource)
		outBody = []byte(vals.Encode())
	}

	cloned := req.Clone(req.Context())
	cloned.Body = io.NopCloser(bytes.NewReader(outBody))
	cloned.ContentLength = int64(len(outBody))
	cloned.Header.Del("Content-Length")
	cloned.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(outBody)), nil
	}
	return base.RoundTrip(cloned)
}
