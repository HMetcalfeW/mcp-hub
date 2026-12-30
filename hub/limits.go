package hub

import (
	"cmp"
	"time"

	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// Limits bound one server. A field that is zero or less takes its default.
type Limits struct {
	Connect         time.Duration // 15s: connect and initialize
	List            time.Duration // 15s: read every page of tools/list
	Call            time.Duration // 5m: one tool call
	Decide          time.Duration // 10s: one answer of the Policy
	Fresh           time.Duration // 10m: how old a tool list may be when it is used
	RetryMax        time.Duration // 5m: the longest pause after failed connects
	Inflight        int           // 8: calls at once on a connection, not those left on a lost one; more wait
	ResponseBytes   int64         // 8 MiB: one HTTP response or one stream event
	Tools           int           // 1000: tools taken from one server
	DefinitionBytes int           // 64 KiB: one tool definition
}

var defaultLimits = Limits{
	Connect:         15 * time.Second,
	List:            15 * time.Second,
	Call:            5 * time.Minute,
	Decide:          10 * time.Second,
	Fresh:           pool.DefaultFresh,
	RetryMax:        5 * time.Minute,
	Inflight:        8,
	ResponseBytes:   8 << 20,
	Tools:           1000,
	DefinitionBytes: 64 << 10,
}

// resolveLimits takes each field from server, else from all, else the default.
func resolveLimits(server, all Limits) Limits {
	d := defaultLimits
	return Limits{
		Connect:         positive(server.Connect, all.Connect, d.Connect),
		List:            positive(server.List, all.List, d.List),
		Call:            positive(server.Call, all.Call, d.Call),
		Decide:          positive(server.Decide, all.Decide, d.Decide),
		Fresh:           positive(server.Fresh, all.Fresh, d.Fresh),
		RetryMax:        positive(server.RetryMax, all.RetryMax, d.RetryMax),
		Inflight:        positive(server.Inflight, all.Inflight, d.Inflight),
		ResponseBytes:   positive(server.ResponseBytes, all.ResponseBytes, d.ResponseBytes),
		Tools:           positive(server.Tools, all.Tools, d.Tools),
		DefinitionBytes: positive(server.DefinitionBytes, all.DefinitionBytes, d.DefinitionBytes),
	}
}

func positive[T cmp.Ordered](values ...T) T {
	var zero T
	for _, v := range values {
		if v > zero {
			return v
		}
	}
	return zero
}
