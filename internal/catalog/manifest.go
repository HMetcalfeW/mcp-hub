package catalog

import (
	"cmp"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

const (
	// maxManifestLen bounds the manifest, which every session pays for. Server
	// names and counts are always listed; tool names fill what is left.
	maxManifestLen = 2000
	manifestPrefix = "Servers: "
	// minNames is the fewest names worth showing of a server that has more.
	minNames = 5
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
// [untrusted] tags. An indexed server's tool names follow its count unless
// [daemon].advertise is "counts". If a server name appears in both cfg and
// untrusted, cfg wins.
func FormatManifestWithUntrusted(
	cat *Catalog,
	cfg *servercfg.Config,
	untrusted map[string]servercfg.ServerConfig,
	profile string,
) string {
	entries := ManifestEntries(cat, cfg, untrusted, profile)
	if len(entries) == 0 {
		return manifestPrefix + "(none)"
	}
	separator := ", "
	parts := make([]string, len(entries))
	for i, e := range entries {
		parts[i] = e.Text
		if e.named {
			separator = "; " // names are separated by commas
		}
	}
	return manifestPrefix + strings.Join(parts, separator)
}

// ManifestEntry is one server's part of the manifest.
type ManifestEntry struct {
	Server string
	Text   string
	named  bool
}

type manifestServer struct {
	name, head string
	names      []string // those that may be shown, sorted
	unshown    int      // tools whose names may not be
}

// ManifestEntries returns the manifest's parts, ordered by server.
func ManifestEntries(
	cat *Catalog,
	cfg *servercfg.Config,
	untrusted map[string]servercfg.ServerConfig,
	profile string,
) []ManifestEntry {
	activeNames, activeMap := activeServersForProfile(cfg, profile)
	untrustedNames, _ := untrustedServersForProfile(cfg, untrusted, profile)
	allNames := slices.Concat(activeNames, untrustedNames)
	slices.Sort(allNames)

	withNames := cfg == nil || cfg.Daemon.Advertise != servercfg.AdvertiseCounts
	servers := make([]manifestServer, len(allNames))
	budget := maxManifestLen - len(manifestPrefix)
	for i, name := range allNames {
		servers[i] = manifestServerFor(cat, name, activeMap, withNames)
		budget -= len(servers[i].head) + len("; ")
	}

	// Shortest first, so that what one server does not need goes to the others.
	order := make([]int, 0, len(servers))
	for i := range servers {
		if len(servers[i].names) > 0 {
			order = append(order, i)
		}
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return cmp.Compare(len(servers[a].tail(len(servers[a].names))), len(servers[b].tail(len(servers[b].names))))
	})
	tails := make([]string, len(servers))
	for done, i := range order {
		share := max(budget, 0) / (len(order) - done)
		all := len(servers[i].names)
		for n := all; n >= min(minNames, all); n-- {
			if t := servers[i].tail(n); len(t) <= share {
				tails[i] = t
				break
			}
		}
		if tails[i] == "" {
			budget -= share // so that the order alone does not pick who has names
		} else {
			budget -= len(tails[i])
		}
	}

	// Where many servers each had too small a share, the room left goes to
	// those that need the least of it.
	free := maxManifestLen - len(manifestPrefix)
	for i := range servers {
		free -= len(servers[i].head) + len("; ") + len(tails[i])
	}
	for _, i := range order {
		if tails[i] != "" {
			continue
		}
		all := len(servers[i].names)
		for n := all; n >= min(minNames, all); n-- {
			if t := servers[i].tail(n); len(t) <= free {
				tails[i], free = t, free-len(t)
				break
			}
		}
	}

	entries := make([]ManifestEntry, len(servers))
	for i, s := range servers {
		entries[i] = ManifestEntry{Server: s.name, Text: s.head + tails[i], named: tails[i] != ""}
	}
	return entries
}

// tail names the first n tools and counts the rest.
func (s manifestServer) tail(n int) string {
	t := ": " + strings.Join(s.names[:n], ", ")
	if more := len(s.names) - n + s.unshown; more > 0 {
		t += " and " + strconv.Itoa(more) + " more"
	}
	return t
}

func manifestServerFor(
	cat *Catalog,
	name string,
	activeMap map[string]servercfg.ServerConfig,
	withNames bool,
) manifestServer {
	out := manifestServer{name: name}
	srv, ok := activeMap[name]
	if !ok {
		out.head = name + "[" + StatusUntrusted + "]"
		return out
	}
	status, entry := ServerIndexStatus(cat, name, srv)
	switch status {
	case StatusIndexed:
		out.head = name + "[" + strconv.Itoa(len(entry.Tools)) + "]"
		if !withNames {
			return out
		}
		for _, te := range entry.Tools {
			if advertisedName.MatchString(te.Name) {
				out.names = append(out.names, te.Name)
			} else {
				out.unshown++
			}
		}
		slices.Sort(out.names)
	case StatusAuthRequired, StatusError:
		out.head = name + "[" + status + "]"
	default:
		out.head = name + "[" + StatusUnindexed + "]"
	}
	return out
}
