package resultcache

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The daemon sends this over its HTTP API and the CLI reads it back.
func TestPinnedSliceJSON(t *testing.T) {
	full, err := json.Marshal(SliceResult{
		ResultID: "res_1", ToolID: "s__t", TotalBytes: 9, Offset: 1,
		Returned: 2, Truncated: true, NextOffset: 3, Content: "ab",
	})
	require.NoError(t, err)
	//nolint:testifylint // the bytes and field order are pinned, not the meaning
	assert.Equal(t, `{"result_id":"res_1","tool_id":"s__t","total_bytes":9,"offset":1,`+
		`"returned_bytes":2,"truncated":true,"next_offset":3,"content":"ab"}`, string(full))

	zero, err := json.Marshal(SliceResult{})
	require.NoError(t, err)
	//nolint:testifylint // as above
	assert.Equal(t, `{"result_id":"","total_bytes":0,"returned_bytes":0,"truncated":false,"content":""}`, string(zero))
}
