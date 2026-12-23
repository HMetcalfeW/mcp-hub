package servercfg

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestShadowsRepoServerByServerAndPolicy(t *testing.T) {
	cfg := &Config{
		Servers: map[string]ServerConfig{"a": {}},
		Policy: PolicyConfig{
			Servers: map[string]ServerPolicy{"b": {}},
			Tools:   map[string]string{"c__run": PolicyAllow},
		},
	}
	for name, want := range map[string]bool{"a": true, "b": true, "c": true, "d": false, "": false} {
		assert.Equal(t, want, cfg.ShadowsRepoServer(name), name)
	}
	assert.False(t, (*Config)(nil).ShadowsRepoServer("a"))
}
