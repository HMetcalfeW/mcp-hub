package core

import "time"

// State is a server's connection state.
type State string

// The states.
const (
	StateIdle           State = "idle" // not connected
	StateReady          State = "ready"
	StateSignInRequired State = "sign_in_required"
	StateUnavailable    State = "unavailable"
)

// ServerInfo is what a server says it is, cut to 128 bytes each.
type ServerInfo struct{ Name, Version string }

// Status is one server now.
type Status struct {
	Name       string
	State      State
	Reason     string // why it cannot be used, never in the server's words; empty when nothing failed
	Cause      string // a word of failure.CauseOf; empty when nothing failed
	HTTPStatus int    // of the failing answer, where there was one

	Tools     int      // those not hidden, up to Server.Tools
	Hidden    int      // listed, and removed by the filter
	Unmatched []string // the filter's patterns that match no tool of the list
	OverLimit int      // not hidden, past Server.Tools
	TooLarge  int      // not hidden, with a definition over Server.DefinitionBytes
	Unusable  int      // no name of its own, or a definition that cannot be read

	Listed          time.Time // when the tool list was last read
	NextTry         time.Time // when an unavailable server is tried again
	ProtocolVersion string    // agreed with the server
	ServerInfo      ServerInfo
}
