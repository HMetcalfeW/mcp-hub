package atomicfile

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/windows"
)

// securityOf returns path's access control list in SDDL form.
func securityOf(t *testing.T, path string) string {
	t.Helper()
	sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
	require.NoError(t, err)
	return sd.String()
}

func TestPrivateDirAccessList(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "private")
	require.NoError(t, EnsurePrivateDir(dir))

	require.NoError(t, EnsurePrivateDir(dir), "a second call finds the list in place")

	sddl := securityOf(t, dir)
	assert.True(t, strings.HasPrefix(sddl, "D:P"), "inheritance must be off: %s", sddl)
	assert.Equal(t, 3, strings.Count(sddl, "("), "user, SYSTEM and Administrators only: %s", sddl)
	for _, broad := range []string{";;;WD)", ";;;BU)", ";;;AU)"} {
		assert.NotContains(t, sddl, broad)
	}

	file := filepath.Join(dir, "tokens.json")
	require.NoError(t, WriteFile(file, []byte("secret"), nil))
	sddl = securityOf(t, file)
	assert.Equal(t, 3, strings.Count(sddl, "("), "files inherit the directory's list: %s", sddl)
}

func TestReplaceHeldFileGivesUp(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "state.json")
	require.NoError(t, WriteFile(path, []byte("old"), nil))
	reader, err := os.Open(path)
	require.NoError(t, err)
	defer func() { _ = reader.Close() }()

	require.ErrorContains(t, WriteFile(path, []byte("new"), nil), "rename")
	assertNoTempFiles(t, filepath.Dir(path))
}

// Without this the skip in RestrictDir could silently never be taken.
func TestAccessListInPlace(t *testing.T) {
	t.Parallel()
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	require.NoError(t, err)
	want, err := privateDescriptor(user.User.Sid)
	require.NoError(t, err)

	dir := filepath.Join(t.TempDir(), "private")
	require.NoError(t, os.Mkdir(dir, 0o700))
	assert.False(t, accessListInPlace(dir, want), "an inherited list: %s", securityOf(t, dir))
	require.NoError(t, RestrictDir(dir))
	assert.True(t, accessListInPlace(dir, want), "after RestrictDir: %s", securityOf(t, dir))
}

func TestSameEntries(t *testing.T) {
	t.Parallel()
	const list = "(A;OICI;FA;;;SY)"
	assert.True(t, sameEntries("D:PAI"+list, "D:P"+list))
	assert.False(t, sameEntries("D:P(A;OICI;FA;;;WD)", "D:P"+list))
	assert.False(t, sameEntries("", ""), "two failed conversions")
	assert.False(t, sameEntries("D:P", "D:P"), "no entries")
	assert.False(t, sameEntries("", "D:P"+list))
}
