package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
)

// ToolsListRequest asks what each server's tools are and what they cost.
type ToolsListRequest struct {
	Server  string `json:"server,omitempty"` // "" is every server
	Profile string `json:"profile,omitempty"`
	Cwd     string `json:"cwd,omitempty"`
}

// ToolsListResponse is every tool of each server, the hidden ones included. It
// is for a person: nothing an agent reads is made from it. Token counts are
// estimates, characters divided by four.
type ToolsListResponse struct {
	Servers []ServerTools `json:"servers"`
}

// ServerTools is one server's part of a ToolsListResponse.
type ServerTools struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	// PassthroughTokens is what the definitions of the tools not hidden cost in
	// passthrough mode, and MetaTokens the server's part of the meta manifest.
	PassthroughTokens int        `json:"passthrough_tokens"`
	MetaTokens        int        `json:"meta_tokens"`
	Tools             []ListTool `json:"tools,omitempty"`
	Unmatched         []string   `json:"unmatched_patterns,omitempty"`
}

// ListTool is one tool of a ToolsListResponse.
type ListTool struct {
	Name     string `json:"name"`
	Tier     string `json:"tier"`
	HiddenBy string `json:"hidden_by,omitempty"`
	Tokens   int    `json:"tokens"`
}

func (d *Daemon) handleToolsList(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var req ToolsListRequest
	if err := decodeJSONBody(r, &req, true); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	resp := d.listTools(r.Context(), req)
	if req.Server != "" && len(resp.Servers) == 0 {
		writeError(w, http.StatusNotFound, "server \""+req.Server+"\" is not available")
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (d *Daemon) listTools(ctx context.Context, req ToolsListRequest) ToolsListResponse {
	cwd := strings.TrimSpace(req.Cwd)
	view := d.resolveEffectiveView(cwd)
	names := matchingServerNames(view.cfg, req.Profile)
	cat := d.ensureServersIndexed(ctx, view, names, cwd)

	// A server is in the manifest twice: with names and as a count.
	chars := map[string]int{}
	shown := d.manifestCatalog(view, cat)
	for _, cfg := range []*config.Config{view.cfg, countsOnly(view.cfg)} {
		for _, e := range catalog.ManifestEntries(shown, cfg, view.untrustedServers, req.Profile) {
			chars[e.Server] += len(e.Text)
		}
	}
	out := ToolsListResponse{Servers: []ServerTools{}}
	for _, name := range names {
		if req.Server != "" && name != req.Server {
			continue
		}
		srv := view.cfg.Servers[name]
		filter := srv.ToolFilter()
		// The catalog's own entry: ServerIndexStatus leaves out hidden tools.
		status, _ := catalog.ServerIndexStatus(cat, name, srv)
		st := ServerTools{Name: name, Status: status, MetaTokens: approxTokens(chars[name])}
		if status == catalog.StatusIndexed {
			var all []string
			for _, te := range cat.Servers[name].Tools {
				if te.Tool == nil {
					continue
				}
				all = append(all, te.Name)
				tool := ListTool{Name: te.Name, HiddenBy: filter.Hidden(te.Name)}
				tier, _, _, _, err := catalog.ClassifyTool(te.Tool, view.cfg.Policy.EffectiveStrictDestructive(name), srv.ReadOnlyOverrides)
				if err == nil {
					tool.Tier = string(tier)
				}
				if raw, err := json.Marshal(buildProxiedTool(name, te.Tool)); err == nil {
					tool.Tokens = approxTokens(len([]rune(string(raw))))
				}
				if tool.HiddenBy == "" {
					st.PassthroughTokens += tool.Tokens
				}
				st.Tools = append(st.Tools, tool)
			}
			st.Unmatched = filter.Unmatched(all)
		}
		out.Servers = append(out.Servers, st)
	}
	return out
}

func approxTokens(chars int) int { return (chars + 3) / 4 }
