package replica

import (
	"context"
	"testing"

	"github.com/longhorn/longhorn-engine/pkg/types"
)

func TestReplicaSyncBothRevisionCounterModes(t *testing.T) {
	for _, rcDisabled := range []bool{true, false} {
		dir := t.TempDir()
		r, err := New(context.Background(), 4*1024*1024, 512, dir, nil, rcDisabled, false, 250, 0, false, false, types.ReplicaStateInitial, 0, "testvol")
		if err != nil {
			t.Fatalf("replica.New(rcDisabled=%v) failed: %v", rcDisabled, err)
		}
		buf := make([]byte, 4096)
		for i := range buf {
			buf[i] = 0xAB
		}
		if _, err := r.WriteAt(buf, 0); err != nil {
			_ = r.Close()
			t.Fatalf("WriteAt(rcDisabled=%v) failed: %v", rcDisabled, err)
		}
		if err := r.Sync(); err != nil {
			_ = r.Close()
			t.Fatalf("Sync(rcDisabled=%v) failed: %v", rcDisabled, err)
		}
		if got := r.syncCount.Load(); got != 1 {
			_ = r.Close()
			t.Fatalf("expected syncCount=1 (rcDisabled=%v), got %d", rcDisabled, got)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close(rcDisabled=%v) failed: %v", rcDisabled, err)
		}
	}
}
