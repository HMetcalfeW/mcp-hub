package daemon

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

const (
	udsInitialPeekTimeout = 50 * time.Millisecond
	maxProbeBodyPeekBytes = 64 << 10 // 64 KiB
)

type wireClientCapabilities struct {
	//nolint:staticcheck // SA1019: decode wire roots capability during SEP-2577 deprecation window
	Roots *mcp.RootCapabilities `json:"roots,omitempty"`
	//nolint:staticcheck // SA1019: decode wire sampling capability during SEP-2577 deprecation window
	Sampling    *mcp.SamplingCapabilities    `json:"sampling,omitempty"`
	Elicitation *mcp.ElicitationCapabilities `json:"elicitation,omitempty"`
}

func (w *wireClientCapabilities) toClientCaps() *mcp.ClientCapabilities {
	if w == nil {
		return &mcp.ClientCapabilities{}
	}
	out := &mcp.ClientCapabilities{
		//nolint:staticcheck // SA1019: populate RootsV2 from wire JSON
		RootsV2: w.Roots,
		//nolint:staticcheck // SA1019: populate Sampling from wire JSON
		Sampling:    w.Sampling,
		Elicitation: w.Elicitation,
	}
	if w.Roots != nil {
		//nolint:staticcheck // SA1019: keep legacy Roots aligned with RootsV2
		out.Roots = *w.Roots
	}
	return out
}

func decodeWireClientCapabilitiesAny(raw any) (*mcp.ClientCapabilities, bool) {
	if caps, ok := raw.(*mcp.ClientCapabilities); ok && caps != nil {
		return cloneClientCaps(caps), true
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil, false
	}
	var wire wireClientCapabilities
	if err := json.Unmarshal(encoded, &wire); err != nil {
		return nil, false
	}
	return wire.toClientCaps(), true
}

func extractRequestProtocolAndCaps(
	req mcp.Request,
	ss *mcp.ServerSession,
) (proto string, caps *mcp.ClientCapabilities, ok bool) {
	if mcp.HasParams(req) {
		meta := req.GetParams().GetMeta()
		if len(meta) > 0 {
			if v, isStr := meta[mcp.MetaKeyProtocolVersion].(string); isStr && v != "" {
				proto = v
			}
			if rawCaps, present := meta[mcp.MetaKeyClientCapabilities]; present && rawCaps != nil {
				if parsed, parsedOK := decodeWireClientCapabilitiesAny(rawCaps); parsedOK {
					return proto, parsed, true
				}
			}
		}
	}
	if ss != nil {
		if initParams := ss.InitializeParams(); initParams != nil {
			// Never read initParams.ProtocolVersion: it holds the client's raw un-negotiated proposal.
			return proto, initParams.Capabilities, true
		}
	}
	return proto, nil, false
}

type initialMCPPeek struct {
	method          string
	caps            *mcp.ClientCapabilities
	protocolVersion string
	hasInit         bool
}

func parseInitialMCPFrame(data []byte) initialMCPPeek {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return initialMCPPeek{}
	}
	if trimmed[0] == '[' {
		var batch []json.RawMessage
		if err := json.Unmarshal(trimmed, &batch); err != nil {
			return initialMCPPeek{}
		}
		var discoverPeek, fallback initialMCPPeek
		for _, item := range batch {
			p := parseSingleMCPFrame(item)
			if p.hasInit {
				return p
			}
			if p.method == httpMCPDiscoverMethod && discoverPeek.method == "" {
				discoverPeek = p
			}
			if fallback.method == "" && p.method != "" {
				fallback = p
			}
		}
		if discoverPeek.method != "" {
			return discoverPeek
		}
		return fallback
	}
	return parseSingleMCPFrame(trimmed)
}

func parseSingleMCPFrame(data []byte) initialMCPPeek {
	var env struct {
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(data, &env); err != nil {
		return initialMCPPeek{}
	}
	peek := initialMCPPeek{method: env.Method}
	if len(env.Params) == 0 {
		return peek
	}
	if env.Method == mcpMethodInitialize {
		var initParams struct {
			ProtocolVersion string                  `json:"protocolVersion"`
			Capabilities    *wireClientCapabilities `json:"capabilities"`
		}
		if err := json.Unmarshal(env.Params, &initParams); err == nil {
			// initialize handshakes always negotiate to <= 2025-11-25 in go-sdk;
			// clamp higher client proposals so pre-acquire seeding never disables client MRTR.
			proto := initParams.ProtocolVersion
			if proto >= modernProtocolVersion {
				proto = pool.LegacyProtocolVersion
			}
			peek.protocolVersion = proto
			peek.caps = initParams.Capabilities.toClientCaps()
			peek.hasInit = true
		}
		return peek
	}

	var metaWrap struct {
		Meta map[string]any `json:"_meta"`
	}
	if err := json.Unmarshal(env.Params, &metaWrap); err != nil || len(metaWrap.Meta) == 0 {
		return peek
	}
	proto, _ := metaWrap.Meta[mcp.MetaKeyProtocolVersion].(string)
	if proto == "" {
		return peek
	}
	rawCaps, ok := metaWrap.Meta[mcp.MetaKeyClientCapabilities]
	if !ok {
		return peek
	}
	caps, decoded := decodeWireClientCapabilitiesAny(rawCaps)
	if !decoded {
		return peek
	}
	peek.protocolVersion = proto
	peek.caps = caps
	peek.hasInit = true
	return peek
}

type restoredRequestBody struct {
	io.Reader
	io.Closer
}

type initialHTTPPeek struct {
	isDiscoverProbe bool
	caps            *mcp.ClientCapabilities
	protocolVersion string
	hasInit         bool
}

func peekHTTPRequestBody(req *http.Request) ([]byte, bool) {
	if req == nil || req.Body == nil {
		return nil, false
	}
	origBody := req.Body
	peeked, err := io.ReadAll(io.LimitReader(origBody, maxProbeBodyPeekBytes+1))
	if err == nil && len(peeked) <= maxProbeBodyPeekBytes {
		req.Body = restoredRequestBody{
			Reader: bytes.NewReader(peeked),
			Closer: origBody,
		}
	} else {
		req.Body = restoredRequestBody{
			Reader: io.MultiReader(bytes.NewReader(peeked), origBody),
			Closer: origBody,
		}
	}
	if err != nil || len(peeked) == 0 || len(peeked) > maxProbeBodyPeekBytes {
		return nil, false
	}
	return peeked, true
}

func peekInitialHTTPMCPRequest(req *http.Request) initialHTTPPeek {
	if req == nil || req.Method != http.MethodPost || req.Header.Get("Mcp-Session-Id") != "" {
		return initialHTTPPeek{}
	}
	protoHeader := req.Header.Get("MCP-Protocol-Version")
	headerMethod := strings.TrimSpace(req.Header.Get("MCP-Method"))
	if protoHeader >= httpMCPProbeVersion && headerMethod == httpMCPDiscoverMethod {
		return initialHTTPPeek{isDiscoverProbe: true}
	}
	peeked, ok := peekHTTPRequestBody(req)
	if !ok {
		return initialHTTPPeek{}
	}
	frame := parseInitialMCPFrame(peeked)
	isProbe := protoHeader >= httpMCPProbeVersion && headerMethod == "" && frame.method == httpMCPDiscoverMethod
	return initialHTTPPeek{
		isDiscoverProbe: isProbe,
		caps:            frame.caps,
		protocolVersion: frame.protocolVersion,
		hasInit:         frame.hasInit,
	}
}

func peekInitialUDSFrame(
	ctx context.Context,
	conn net.Conn,
	br *bufio.Reader,
) (peek initialMCPPeek, replayBR *bufio.Reader, closedEarly bool) {
	buf := drainBufferedReader(br)
	if p, ok := tryParseCompleteFramePrefix(buf); ok {
		return p, bufferedReplayReader(buf), false
	}
	if conn == nil || ctx.Err() != nil {
		return initialMCPPeek{}, bufferedReplayReader(buf), false
	}

	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetReadDeadline(aLongTimeAgo)
	})
	_ = conn.SetReadDeadline(time.Now().Add(udsInitialPeekTimeout))

	var chunk [earlyReadChunkBytes]byte
	for len(buf) < maxProbeBodyPeekBytes {
		readCap := min(len(chunk), maxProbeBodyPeekBytes-len(buf))
		n, err := conn.Read(chunk[:readCap])
		if n > 0 {
			buf = append(buf, chunk[:n]...)
			if p, ok := tryParseCompleteFramePrefix(buf); ok {
				peek = p
				break
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) && len(buf) == 0 {
				closedEarly = true
			}
			break
		}
	}

	stopCancel()
	_ = conn.SetReadDeadline(time.Time{})

	if !peek.hasInit && len(buf) > 0 {
		if p, ok := tryParseCompleteFramePrefix(buf); ok {
			peek = p
		}
	}
	return peek, bufferedReplayReader(buf), closedEarly
}

func tryParseCompleteFramePrefix(buf []byte) (initialMCPPeek, bool) {
	if len(buf) == 0 {
		return initialMCPPeek{}, false
	}
	if nl := bytes.IndexByte(buf, '\n'); nl >= 0 {
		line := bytes.TrimSpace(buf[:nl])
		if len(line) > 0 {
			p := parseInitialMCPFrame(line)
			if p.hasInit || p.method != "" {
				return p, true
			}
		}
	}
	trimmed := bytes.TrimSpace(buf)
	if len(trimmed) > 0 && json.Valid(trimmed) {
		p := parseInitialMCPFrame(trimmed)
		if p.hasInit || p.method != "" {
			return p, true
		}
	}
	return initialMCPPeek{}, false
}

func bufferedReplayReader(buf []byte) *bufio.Reader {
	if len(buf) == 0 {
		return nil
	}
	r := bufio.NewReaderSize(bytes.NewReader(buf), max(len(buf), 16))
	_, _ = r.Peek(len(buf))
	return r
}
