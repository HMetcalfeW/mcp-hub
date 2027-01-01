package core

import (
	"context"

	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// ResendIfUnrun makes a request on u with try, which says whether the server may
// have run it. Where it failed, cannot have run and u is over, it is made once
// more, on the connection reconnect gives, if that gives one.
func ResendIfUnrun(ctx context.Context, u *pool.Upstream,
	reconnect func(ctx context.Context, lost *pool.Upstream) *pool.Upstream,
	try func(u *pool.Upstream) (mayHaveRun bool, err error),
) {
	mayHaveRun, err := try(u)
	if err == nil || mayHaveRun || ctx.Err() != nil || u.Healthy() {
		return
	}
	if fresh := reconnect(ctx, u); fresh != nil {
		_, _ = try(fresh)
	}
}
