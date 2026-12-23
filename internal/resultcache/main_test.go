package resultcache

import (
	"os"
	"testing"

	"github.com/HMetcalfeW/mcp-hub/internal/testutil"
)

func TestMain(m *testing.M) { os.Exit(testutil.RunWithThrowawayHome(m.Run)) }
