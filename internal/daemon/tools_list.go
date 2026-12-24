package daemon

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/HMetcalfeW/mcp-hub/internal/catalog"
	"github.com/HMetcalfeW/mcp-hub/internal/config"
	"github.com/HMetcalfeW/mcp-hub/internal/pool"
)

// ToolsListRequest asks what each server's tools are and why any is missing.
type ToolsListRequest struct {
	Server  string `json:"server,omitempty"` // "" is every server
	Profile string `json:"profile,omitempty"`
	Cwd     string `json:"cwd,omitempty"`
}

// ToolsListResponse is every tool of each server, the hidden ones included. It
// is for a person: nothing an agent reads is made from it.
type ToolsListResponse struct {
	Servers []ServerTools `json:"servers"`
}

// ServerTools is one server's part of a ToolsListResponse.
type ServerTools struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	// Reason is why none of the server's tools can be used, when that is so.
	Reason    *Reason    `json:"reason,omitempty"`
	Tools     []ListTool `json:"tools,omitempty"`
	Unmatched []string   `json:"unmatched_patterns,omitempty"`
}

// ListTool is one tool of a ToolsListResponse.
type ListTool struct {
	Name string `json:"name"`
	Tier string `json:"tier"`
	// Reason is why the tool is missing from what an agent sees.
	Reason *Reason `json:"reason,omitempty"`
}

// Reason says why a tool, or all of a server's, is missing. A program goes by
// Code, which for a server is its status; more codes may be added.
type Reason struct {
	Code   string `json:"code"`
	Detail string `json:"detail,omitempty"` // for a person
}

// The codes of one tool.
const (
	ReasonHidden   = "hidden"   // only_tools or hide_tools removes it
	ReasonUnusable = "unusable" // no name of its own: none, or listed before
)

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
	untrusted := matchingServerNames(&config.Config{Servers: view.untrustedServers}, req.Profile)
	all := slices.Concat(names, untrusted)
	slices.Sort(all)
	byName := aggregatePoolStatuses(d.pool.Status())
	lastErrors, authErrors := d.serverErrorsSnapshot()

	out := ToolsListResponse{Servers: []ServerTools{}}
	for _, name := range slices.Compact(all) {
		if req.Server != "" && name != req.Server {
			continue
		}
		if _, ok := view.cfg.Servers[name]; !ok {
			out.Servers = append(out.Servers, ServerTools{
				Name: name, Status: catalog.StatusUntrusted,
				Reason: &Reason{Code: catalog.StatusUntrusted, Detail: UntrustedServerMessage(name, config.TrustStatusUntrusted)},
			})
			continue
		}
		st := listServerTools(view.cfg, cat, name)
		// The catalog knows nothing of a server that stopped working since.
		st.apply(serverStatus(view, cat, name, "", byName, lastErrors, authErrors))
		out.Servers = append(out.Servers, st)
	}
	return out
}

// apply takes over that a server cannot be used now, as `hub ls` says it.
func (st *ServerTools) apply(now ServerStatus) {
	switch now.State {
	case StateAuthRequired:
		st.Status = catalog.StatusAuthRequired
	case pool.StateError:
		st.Status = catalog.StatusError
	default:
		return
	}
	st.Reason = &Reason{Code: st.Status, Detail: now.LastError}
}

func listServerTools(cfg *config.Config, cat *catalog.Catalog, name string) ServerTools {
	srv := cfg.Servers[name]
	filter := srv.ToolFilter()
	status, entry := catalog.ServerIndexStatus(cat, name, srv)
	st := ServerTools{Name: name, Status: status}
	if status != catalog.StatusIndexed {
		st.Reason = &Reason{Code: status}
		if status != catalog.StatusUnindexed {
			st.Reason.Detail = redactServerErrorText(entry.LastError, srv.URL)
		}
		return st
	}
	var all []string
	seen := map[string]bool{}
	// The catalog's own entry: ServerIndexStatus leaves out hidden tools.
	for _, te := range cat.Servers[name].Tools {
		if te.Tool == nil {
			continue
		}
		all = append(all, te.Name)
		tool := ListTool{Name: te.Name}
		tier, _, _, _, err := catalog.ClassifyTool(te.Tool, cfg.Policy.EffectiveStrictDestructive(name), srv.ReadOnlyOverrides)
		if err == nil {
			tool.Tier = string(tier)
		}
		switch by := filter.Hidden(te.Name); {
		case by != "":
			tool.Reason = &Reason{Code: ReasonHidden, Detail: by}
		case te.Name == "" || seen[te.Name]:
			tool.Reason = &Reason{Code: ReasonUnusable, Detail: "name missing or listed twice"}
		}
		seen[te.Name] = true
		st.Tools = append(st.Tools, tool)
	}
	st.Unmatched = filter.Unmatched(all)
	return st
}
