package guard

import (
	"encoding/json"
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
