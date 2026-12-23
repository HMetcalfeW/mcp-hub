package guard

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStateApprovesOneCallOnce(t *testing.T) {
	c := NewConfirmer(ConfirmerOptions{})
	args := json.RawMessage(`{"id":1,"force":true}`)
	state, err := c.Mint(TierWrite, "srv__tool", args)
	require.NoError(t, err)

	require.Error(t, c.Redeem(state, TierDestructive, "srv__tool", args))
	require.Error(t, c.Redeem(state, TierWrite, "srv__other", args))
	require.Error(t, c.Redeem(state, TierWrite, "srv__tool", json.RawMessage(`{"id":2,"force":true}`)))
	require.Error(t, NewConfirmer(ConfirmerOptions{}).Redeem(state, TierWrite, "srv__tool", args))

	// Key order is not part of the call, and a refusal above did not spend the state.
	require.NoError(t, c.Redeem(state, TierWrite, "srv__tool", json.RawMessage(`{"force":true,"id":1}`)))
	assert.ErrorContains(t, c.Redeem(state, TierWrite, "srv__tool", args), "already used")
}

func TestStateRefusesArgumentsThatAreNotJSON(t *testing.T) {
	c := NewConfirmer(ConfirmerOptions{})
	_, err := c.Mint(TierWrite, "srv__tool", json.RawMessage(`{`))
	require.Error(t, err)
	assert.Error(t, c.Redeem("v1.0.0.0", TierWrite, "srv__tool", json.RawMessage(`{`)))
}
