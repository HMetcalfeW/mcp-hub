package pool

import (
	"reflect"
	"slices"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Lists is what was last read from a server. Nothing changes one: a read makes
// another, so whoever holds one sees the same lists for as long as it likes.
// The getters copy the slices. The definitions of resources and prompts are
// copied too; those of tools are shared, and are not to be changed.
type Lists struct {
	tools             []*mcp.Tool
	resources         []*mcp.Resource
	resourceTemplates []*mcp.ResourceTemplate
	prompts           []*mcp.Prompt

	toolsRead listMark // of the read that gave tools
	allRead   listMark // of the last FreshLists that read every list
	version   uint64   // of the read that gave tools

	unchangedSince time.Time // when the connection was made; zero once its tools have changed
	outdated       bool      // a sync has found a tool that these, which have never changed, lack
}

// Tools returns the tool definitions.
func (l *Lists) Tools() []*mcp.Tool { return slices.Clone(l.tools) }

// Resources returns a copy of the resource definitions.
func (l *Lists) Resources() []*mcp.Resource { return cloneResources(l.resources) }

// ResourceTemplates returns a copy of the resource template definitions.
func (l *Lists) ResourceTemplates() []*mcp.ResourceTemplate {
	return cloneResourceTemplates(l.resourceTemplates)
}

// Prompts returns a copy of the prompt definitions.
func (l *Lists) Prompts() []*mcp.Prompt { return clonePrompts(l.prompts) }

// sameTools reports that both hold the same tool definitions in the same order.
func (l *Lists) sameTools(o *Lists) bool { return reflect.DeepEqual(l.tools, o.tools) }

// lacksToolOf reports that o has a tool definition that l has not.
func (l *Lists) lacksToolOf(o *Lists) bool {
	return slices.ContainsFunc(o.tools, func(t *mcp.Tool) bool {
		return !slices.ContainsFunc(l.tools, func(own *mcp.Tool) bool { return reflect.DeepEqual(own, t) })
	})
}

// sameOthers is sameTools for the other three lists.
func (l *Lists) sameOthers(o *Lists) bool {
	return reflect.DeepEqual(l.resources, o.resources) &&
		reflect.DeepEqual(l.resourceTemplates, o.resourceTemplates) && reflect.DeepEqual(l.prompts, o.prompts)
}

// Version is another for every read of the tools of one Upstream.
func (l *Lists) Version() uint64 { return l.version }

// ToolsReadAt is when the tools were read. After RereadTools went on with old
// ones it is an earlier time that has them read again in unheardFresh.
func (l *Lists) ToolsReadAt() time.Time { return l.toolsRead.at }

// OutdatedSince is when the connection was made, for one whose tools a sync has
// found to be out of date: see Pool.ListAgain. It is false for any other.
func (l *Lists) OutdatedSince() (time.Time, bool) { return l.unchangedSince, l.outdated }

// Lists returns the lists as they are now.
func (u *Upstream) Lists() *Lists {
	if l := u.lists.Load(); l != nil {
		return l
	}
	return &Lists{}
}

// publish replaces the lists with what change makes of a copy of them. change
// runs again when another publish came first.
func (u *Upstream) publish(change func(*Lists)) {
	for {
		held := u.lists.Load()
		next := *u.Lists()
		change(&next)
		if u.lists.CompareAndSwap(held, &next) {
			return
		}
	}
}

func (u *Upstream) toolCount() int { return len(u.Lists().tools) }

// Tools returns a shallow copy of the cached tool definitions for this upstream.
func (u *Upstream) Tools() []*mcp.Tool { return u.Lists().Tools() }

// Resources returns a defensive copy of the cached resource definitions for this upstream.
func (u *Upstream) Resources() []*mcp.Resource { return u.Lists().Resources() }

// ResourceTemplates returns a defensive copy of the cached resource template definitions.
func (u *Upstream) ResourceTemplates() []*mcp.ResourceTemplate { return u.Lists().ResourceTemplates() }

// Prompts returns a defensive copy of the cached prompt definitions for this upstream.
func (u *Upstream) Prompts() []*mcp.Prompt { return u.Lists().Prompts() }
