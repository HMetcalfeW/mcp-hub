package hub

import "time"

// SetCloseGrace shortens the wait for a server that does not answer. Call it
// before SetServers.
func SetCloseGrace(h *Hub, d time.Duration) { h.closeGrace = d }
