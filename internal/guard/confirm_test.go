package guard

import (
	"encoding/json"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStateApprovesOneCallOnce(t *testing.T) {
	c := NewConfirmer(ConfirmerOptions{})
	asked := Subject{Caller: "one", Tool: "srv__tool", Hash: "h1", Tier: TierWrite, Args: json.RawMessage(`{"id":1,"force":true}`)}
	state, err := c.Mint(asked)
	require.NoError(t, err)

	for name, change := range map[string]func(*Subject){
		"caller":     func(s *Subject) { s.Caller = "two" },
		"tool":       func(s *Subject) { s.Tool = "srv__other" },
		"definition": func(s *Subject) { s.Hash = "h2" },
		"tier":       func(s *Subject) { s.Tier = TierDestructive },
		"arguments":  func(s *Subject) { s.Args = json.RawMessage(`{"id":2,"force":true}`) },
	} {
		other := asked
		change(&other)
		require.Error(t, c.Redeem(state, other), name)
	}
	require.Error(t, NewConfirmer(ConfirmerOptions{}).Redeem(state, asked), "another process, or after a restart")

	// Key order is not part of the call, and a refusal above did not spend the state.
	reordered := asked
	reordered.Args = json.RawMessage(`{"force":true,"id":1}`)
	require.NoError(t, c.Redeem(state, reordered))
	assert.ErrorContains(t, c.Redeem(state, asked), "already used")
}

func TestStateRefusesArgumentsThatAreNotJSON(t *testing.T) {
	c := NewConfirmer(ConfirmerOptions{})
	s := Subject{Tool: "srv__tool", Tier: TierWrite, Args: json.RawMessage(`{`)}
	_, err := c.Mint(s)
	require.Error(t, err)
	assert.Error(t, c.Redeem("v1.0.0.0", s))
}

func TestSpentStateStaysSpentAfterTheSetOverflows(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := NewConfirmer(ConfirmerOptions{MaxNonces: 2, Now: func() time.Time { return now }})
	s := Subject{Tool: "srv__tool", Tier: TierWrite}
	mint := func() string {
		state, err := c.Mint(s)
		require.NoError(t, err)
		return state
	}
	spend := func() string {
		state := mint()
		require.NoError(t, c.Redeem(state, s))
		return state
	}
	first, unused := spend(), mint()
	for range 5 {
		now = now.Add(time.Second)
		spend()
	}
	require.ErrorContains(t, c.Redeem(first, s), "can no longer be checked")
	// One never used but as old is refused too: the two cannot be told apart.
	require.ErrorContains(t, c.Redeem(unused, s), "can no longer be checked")
	assert.LessOrEqual(t, len(c.consumed), 2)
}

func TestSpentStateStaysSpentWhenTheClockGoesBack(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := start
	c := NewConfirmer(ConfirmerOptions{TTL: time.Minute, Now: func() time.Time { return now }})
	s := Subject{Tool: "srv__tool", Tier: TierWrite}
	first, err := c.Mint(s)
	require.NoError(t, err)
	require.NoError(t, c.Redeem(first, s))

	// Using another state after the first expired drops the first from the set.
	now = start.Add(2 * time.Minute)
	second, err := c.Mint(s)
	require.NoError(t, err)
	require.NoError(t, c.Redeem(second, s))

	now = start
	require.Error(t, c.Redeem(first, s))
}

func TestApprovalsWorkAfterTheClockIsSetBack(t *testing.T) {
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	now := start
	c := NewConfirmer(ConfirmerOptions{Now: func() time.Time { return now }})
	s := Subject{Tool: "srv__tool", Tier: TierWrite}
	spend := func() (string, error) {
		state, err := c.Mint(s)
		require.NoError(t, err)
		return state, c.Redeem(state, s)
	}
	first, err := spend()
	require.NoError(t, err)
	now = start.Add(6 * time.Minute)
	_, err = spend()
	require.NoError(t, err)

	now = start.Add(-time.Hour)
	_, err = spend()
	require.NoError(t, err)
	now = start.Add(time.Minute)
	require.Error(t, c.Redeem(first, s), "still spent when the clock comes forward again")
}

func TestOneCallerCannotVoidAnothersApprovals(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := NewConfirmer(ConfirmerOptions{MaxNonces: 2, Now: func() time.Time { return now }})
	mine := Subject{Caller: "mine", Tool: "srv__tool", Tier: TierWrite}
	theirs := Subject{Caller: "theirs", Tool: "srv__tool", Tier: TierWrite}
	waiting, err := c.Mint(mine)
	require.NoError(t, err)
	spent, err := c.Mint(mine)
	require.NoError(t, err)
	require.NoError(t, c.Redeem(spent, mine))

	for range 5 {
		now = now.Add(time.Second)
		state, err := c.Mint(theirs)
		require.NoError(t, err)
		require.NoError(t, c.Redeem(state, theirs))
	}
	require.NoError(t, c.Redeem(waiting, mine))
	require.ErrorContains(t, c.Redeem(spent, mine), "already used", "nor make room by forgetting what another used")
}

func TestStateCannotBeGivenALaterExpiry(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := NewConfirmer(ConfirmerOptions{Now: func() time.Time { return now }})
	s := Subject{Tool: "srv__tool", Tier: TierWrite}
	state, err := c.Mint(s)
	require.NoError(t, err)

	parts := strings.Split(state, ".")
	parts[1] = strconv.FormatInt(now.Add(24*time.Hour).Unix(), 10)
	now = now.Add(time.Hour)
	require.Error(t, c.Redeem(strings.Join(parts, "."), s))
}

func TestStateRefusesRepeatedKeys(t *testing.T) {
	c := NewConfirmer(ConfirmerOptions{})
	state, err := c.Mint(Subject{Tool: "srv__tool", Tier: TierWrite, Args: json.RawMessage(`{"n":2,"o":[{"k":1}]}`)})
	require.NoError(t, err)
	for _, args := range []string{`{"n":1,"n":2,"o":[{"k":1}]}`, `{"n":2,"o":[{"k":0,"k":1}]}`} {
		s := Subject{Tool: "srv__tool", Tier: TierWrite, Args: json.RawMessage(args)}
		require.ErrorContains(t, c.Redeem(state, s), "repeated", args)
		_, err := c.Mint(s)
		require.ErrorContains(t, err, "repeated", args)
	}
}

func TestStateDoesNotOutliveItsLifetimeWhenTheClockGoesBack(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	c := NewConfirmer(ConfirmerOptions{Now: func() time.Time { return now }})
	s := Subject{Tool: "srv__tool", Tier: TierWrite}
	state, err := c.Mint(s)
	require.NoError(t, err)

	now = now.Add(-time.Hour)
	require.ErrorContains(t, c.Redeem(state, s), "expired")
}

// The key is replaced, and the used set emptied with it, while a replay sits
// between its signature check and its nonce.
func TestKeyCannotChangeWhileAStateIsChecked(t *testing.T) {
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	var clock atomic.Pointer[time.Time]
	var reads atomic.Int32
	var replaying atomic.Bool
	var meanwhile func()
	clock.Store(&start)
	c := NewConfirmer(ConfirmerOptions{MaxNonces: 1, Now: func() time.Time {
		now := *clock.Load()
		// A check reads the clock for the key, then for the expiry.
		if replaying.Load() && reads.Add(1) == 2 {
			replaying.Store(false)
			meanwhile()
		}
		return now
	}})
	s := Subject{Tool: "srv__tool", Tier: TierWrite}
	spend := func() string {
		state, err := c.Mint(s)
		require.NoError(t, err)
		require.NoError(t, c.Redeem(state, s))
		return state
	}
	spend()
	later := start.Add(time.Second)
	clock.Store(&later)
	used := spend() // drops the first, whose expiry a clock set back puts out of reach

	rotated := make(chan struct{})
	meanwhile = func() {
		back := start.Add(-time.Hour)
		clock.Store(&back)
		go func() {
			defer close(rotated)
			_, err := c.Mint(s)
			assert.NoError(t, err)
		}()
		select {
		case <-rotated:
		case <-time.After(200 * time.Millisecond): // it waits for the check to end
		}
	}
	replaying.Store(true)
	require.Error(t, c.Redeem(used, s))
	<-rotated
}
