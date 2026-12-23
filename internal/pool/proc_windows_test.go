package pool

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestPlatformEnvKeys(t *testing.T) {
	t.Parallel()
	env := buildEnv(UpstreamSpec{Scope: ScopeShared}, func(string) (string, bool) { return "v", true })
	for _, key := range []string{"SystemRoot", "PATHEXT", "ComSpec", "USERPROFILE", "APPDATA", "LOCALAPPDATA"} {
		assert.Contains(t, env, key+"=v")
	}
	for _, key := range platformEnvKeys {
		for _, secret := range []string{"TOKEN", "SECRET", "PASSWORD", "KEY", "CREDENTIAL"} {
			assert.NotContains(t, strings.ToUpper(key), secret)
		}
	}
}
