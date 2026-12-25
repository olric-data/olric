package olric

import (
	"context"
	"testing"
)

// GetPut on a missing key returns a response with no entry. TTL and
// Timestamp must not dereference it.
func TestGetResponse_NilEntryTTLAndTimestamp(t *testing.T) {
	dm := newTestEmbeddedDMap(t)
	gr, err := dm.GetPut(context.Background(), "missing-key", "value")
	if err != nil {
		t.Fatalf("GetPut: %v", err)
	}
	if ttl := gr.TTL(); ttl != 0 {
		t.Fatalf("TTL on nil entry = %d, want 0", ttl)
	}
	if ts := gr.Timestamp(); ts != 0 {
		t.Fatalf("Timestamp on nil entry = %d, want 0", ts)
	}
}
