package servercfg

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// The values of [daemon].advertise. Empty is AdvertiseNames.
const (
	AdvertiseNames  = "names"
	AdvertiseCounts = "counts"
)

// ErrToolHidden reports a tool that only_tools or hide_tools removes.
var ErrToolHidden = errors.New("tool is hidden")

// ToolFilter is which of one server's tools may be seen and called. A pattern
// is a name, in which "*" stands for any run of characters. Nothing else is
// special, and letter case counts.
type ToolFilter struct {
	Only []string // nil is every tool
	Hide []string // wins over Only
}

// ToolFilter returns the server's only_tools and hide_tools settings.
func (s ServerConfig) ToolFilter() ToolFilter {
	return ToolFilter{Only: s.OnlyTools, Hide: s.HideTools}
}

// Active reports whether any tool can be hidden.
func (f ToolFilter) Active() bool { return f.Only != nil || len(f.Hide) > 0 }

// Hidden names the setting that hides the tool, or returns "".
func (f ToolFilter) Hidden(name string) string {
	for _, p := range f.Hide {
		if matchPattern(p, name) {
			return fmt.Sprintf("hide_tools = %q", p)
		}
	}
	if f.Only != nil && !slices.ContainsFunc(f.Only, func(p string) bool { return matchPattern(p, name) }) {
		return "only_tools"
	}
	return ""
}

// Unmatched returns the settings' patterns that match none of names, each once
// and as written.
func (f ToolFilter) Unmatched(names []string) []string {
	var out []string
	for _, list := range f.lists() {
		for _, p := range list.patterns {
			if !slices.Contains(out, p) && !slices.ContainsFunc(names, func(n string) bool { return matchPattern(p, n) }) {
				out = append(out, p)
			}
		}
	}
	return out
}

type patternList struct {
	setting  string
	patterns []string
}

func (f ToolFilter) lists() []patternList {
	return []patternList{{"only_tools", f.Only}, {"hide_tools", f.Hide}}
}

func matchPattern(pattern, name string) bool {
	parts := strings.Split(pattern, "*")
	if len(parts) == 1 {
		return pattern == name
	}
	name, ok := strings.CutPrefix(name, parts[0])
	if !ok {
		return false
	}
	if name, ok = strings.CutSuffix(name, parts[len(parts)-1]); !ok {
		return false
	}
	for _, part := range parts[1 : len(parts)-1] {
		if _, name, ok = strings.Cut(name, part); !ok {
			return false
		}
	}
	return true
}

// ValidateToolFilter checks the patterns of only_tools and hide_tools. An
// empty only_tools is refused: written back it would read as no list at all.
func ValidateToolFilter(f ToolFilter) error {
	if f.Only != nil && len(f.Only) == 0 {
		return fmt.Errorf("%w: only_tools is empty; remove it to allow every tool, or set hide_tools = [\"*\"] to hide them all",
			ErrInvalidServer)
	}
	for _, list := range f.lists() {
		for _, p := range list.patterns {
			if p == "" || strings.TrimSpace(p) != p {
				return fmt.Errorf("%w: %s pattern %q must be a tool name, or one with \"*\", without surrounding spaces",
					ErrInvalidServer, list.setting, p)
			}
		}
	}
	return nil
}
