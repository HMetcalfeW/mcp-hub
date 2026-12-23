package catalog

import (
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

const (
	// maxManifestLen is the longest line that names tools. Every session pays
	// for it; a longer one gives the counts alone.
	maxManifestLen = 2000
	manifestPrefix = "Servers: "
)

// advertisedName is what a tool name may hold to be written into a model's
// instructions: a server chooses its names, and a long one can read as a
// sentence.
var advertisedName = regexp.MustCompile(`^[A-Za-z0-9_./-]{1,48}$`)

// FormatManifest produces a deterministic, compact one-line manifest listing
// all profile-active configured servers with [N], [auth_required], [error], or
// [unindexed] tags.
func FormatManifest(cat *Catalog, cfg *servercfg.Config, profile string) string {
	return FormatManifestWithUntrusted(cat, cfg, nil, profile)
}

// FormatManifestWithUntrusted produces a deterministic, compact one-line
// manifest listing all profile-active configured servers plus profile-matching
// untrusted repo servers with [N], [auth_required], [error], [unindexed], or
// [untrusted] tags. An indexed server's tool names follow its count when the
// line holds them all. If a server name appears in both cfg and untrusted, cfg
// wins.
func FormatManifestWithUntrusted(
	cat *Catalog,
	cfg *servercfg.Config,
	untrusted map[string]servercfg.ServerConfig,
	profile string,
) string {
	return formatManifest(cat, cfg, untrusted, profile, true)
}

// FormatCountsWithUntrusted is FormatManifestWithUntrusted without tool names.
func FormatCountsWithUntrusted(
	cat *Catalog,
	cfg *servercfg.Config,
	untrusted map[string]servercfg.ServerConfig,
	profile string,
) string {
	return formatManifest(cat, cfg, untrusted, profile, false)
}

func formatManifest(
	cat *Catalog,
	cfg *servercfg.Config,
	untrusted map[string]servercfg.ServerConfig,
	profile string,
	withNames bool,
) string {
	activeNames, activeMap := activeServersForProfile(cfg, profile)
	untrustedNames, _ := untrustedServersForProfile(cfg, untrusted, profile)
	allNames := slices.Concat(activeNames, untrustedNames)
	if len(allNames) == 0 {
		return manifestPrefix + "(none)"
	}
	slices.Sort(allNames)

	counts, named := make([]string, len(allNames)), make([]string, len(allNames))
	anyNames := false
	for i, name := range allNames {
		head, names := manifestServer(cat, name, activeMap)
		counts[i], named[i] = head, head+names
		anyNames = anyNames || names != ""
	}
	if anyNames && withNames {
		// Names are separated by commas, so the servers are not.
		if line := manifestPrefix + strings.Join(named, "; "); len(line) <= maxManifestLen {
			return line
		}
	}
	return manifestPrefix + strings.Join(counts, ", ")
}

// manifestServer is a server's name and tag, and what follows them when the
// line names tools.
func manifestServer(cat *Catalog, name string, activeMap map[string]servercfg.ServerConfig) (head, names string) {
	srv, ok := activeMap[name]
	if !ok {
		return name + "[" + StatusUntrusted + "]", ""
	}
	status, entry := ServerIndexStatus(cat, name, srv)
	switch status {
	case StatusIndexed:
		head = name + "[" + strconv.Itoa(len(entry.Tools)) + "]"
	case StatusAuthRequired, StatusError:
		return name + "[" + status + "]", ""
	default:
		return name + "[" + StatusUnindexed + "]", ""
	}
	var shown []string
	for _, te := range entry.Tools {
		if advertisedName.MatchString(te.Name) {
			shown = append(shown, te.Name)
		}
	}
	if len(shown) == 0 {
		return head, ""
	}
	slices.Sort(shown)
	names = ": " + strings.Join(shown, ", ")
	if more := len(entry.Tools) - len(shown); more > 0 {
		names += " and " + strconv.Itoa(more) + " more"
	}
	return head, names
}
