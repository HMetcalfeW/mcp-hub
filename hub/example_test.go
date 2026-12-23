package hub_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/hub"
)

// A program that embeds the hub: read-only tools run, others are shown to a
// person first.
func Example() {
	url, stop := exampleServer()
	defer stop()
	if err := run(context.Background(), url); err != nil {
		log.Print(err)
	}

	// Output:
	// found notes__add_note of tier write
	// record: notes add_note asked, sent false
	// approved: the tool is not known to be read-only
	// record: notes add_note ok, sent true
	// added milk
}

func run(ctx context.Context, url string) error {
	h, err := hub.New(hub.Options{
		Name:    "example",
		Version: "1.0.0",
		Observe: func(_ context.Context, r hub.CallRecord) {
			fmt.Printf("record: %s %s %s, sent %v\n", r.Server, r.Tool, r.Outcome, r.Sent)
		},
	})
	if err != nil {
		return err
	}
	defer func() {
		if err := h.Close(ctx); err != nil {
			log.Print(err)
		}
	}()
	if err := h.SetServers([]hub.Server{{Name: "notes", URL: url}}); err != nil {
		return err
	}

	found, err := h.Search(ctx, hub.SearchRequest{Query: "add a note"})
	if err != nil {
		return err
	}
	tool := found.Matches[0].Tool
	fmt.Println("found", tool.ID, "of tier", tool.Tier)

	call := hub.CallRequest{ID: tool.ID, Caller: "session-1", Args: json.RawMessage(`{"text":"milk"}`)}
	res, err := h.Call(ctx, call)
	var ask *hub.ApprovalError
	if errors.As(err, &ask) {
		// Show ask.Tool, call.Args and ask.Reason to a person, then:
		fmt.Println("approved:", ask.Reason)
		call.Approval = ask.State
		res, err = h.Call(ctx, call)
	}
	if err != nil {
		return err
	}
	fmt.Println(res.Result.Content[0].(*mcp.TextContent).Text)
	return nil
}

// exampleServer stands for a real MCP server.
func exampleServer() (url string, stop func()) {
	server := mcp.NewServer(&mcp.Implementation{Name: "notes", Version: "1"}, nil)
	type note struct {
		Text string `json:"text"`
	}
	mcp.AddTool(server, &mcp.Tool{Name: "add_note", Description: "Add a note"},
		func(_ context.Context, _ *mcp.CallToolRequest, in note) (*mcp.CallToolResult, any, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "added " + in.Text}}}, nil, nil
		})
	ts := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, nil))
	return ts.URL, ts.Close
}
