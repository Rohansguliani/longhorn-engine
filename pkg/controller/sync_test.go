package controller

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/longhorn/longhorn-engine/pkg/types"
)

type fakeSyncBackend struct {
	supportsSync bool
	syncErr      error
	syncCalls    atomic.Int32
}

func (f *fakeSyncBackend) ReadAt(p []byte, off int64) (int, error)       { return len(p), nil }
func (f *fakeSyncBackend) WriteAt(p []byte, off int64) (int, error)      { return len(p), nil }
func (f *fakeSyncBackend) UnmapAt(length uint32, off int64) (int, error) { return int(length), nil }
func (f *fakeSyncBackend) Sync() error {
	f.syncCalls.Add(1)
	return f.syncErr
}
func (f *fakeSyncBackend) SupportsSync() bool { return f.supportsSync }
func (f *fakeSyncBackend) Close() error       { return nil }
func (f *fakeSyncBackend) Snapshot(string, bool, string, map[string]string) error {
	return nil
}
func (f *fakeSyncBackend) Expand(int64) error                 { return nil }
func (f *fakeSyncBackend) Size() (int64, error)               { return 4096, nil }
func (f *fakeSyncBackend) SectorSize() (int64, error)         { return 512, nil }
func (f *fakeSyncBackend) GetRevisionCounter() (int64, error) { return 0, nil }
func (f *fakeSyncBackend) SetRevisionCounter(int64) error     { return nil }
func (f *fakeSyncBackend) GetState() (string, error)          { return string(types.ReplicaStateOpen), nil }
func (f *fakeSyncBackend) GetMonitorChannel() types.MonitorChannel {
	return make(types.MonitorChannel, 1)
}
func (f *fakeSyncBackend) StopMonitoring()                             {}
func (f *fakeSyncBackend) IsRevisionCounterDisabled() (bool, error)    { return true, nil }
func (f *fakeSyncBackend) GetLastModifyTime() (int64, error)           { return 0, nil }
func (f *fakeSyncBackend) GetHeadFileSize() (int64, error)             { return 4096, nil }
func (f *fakeSyncBackend) GetUnmapMarkSnapChainRemoved() (bool, error) { return false, nil }
func (f *fakeSyncBackend) SetUnmapMarkSnapChainRemoved(bool) error     { return nil }
func (f *fakeSyncBackend) ResetRebuild() error                         { return nil }
func (f *fakeSyncBackend) SetSnapshotMaxCount(int) error               { return nil }
func (f *fakeSyncBackend) SetSnapshotMaxSize(int64) error              { return nil }
func (f *fakeSyncBackend) GetSnapshotCountAndSizeUsage() (int, int, int64, error) {
	return 0, 0, 0, nil
}

func newTestControllerWithBackends(backends map[string]*fakeSyncBackend, modes map[string]types.Mode) *Controller {
	c := &Controller{
		VolumeName: "test-vol",
		size:       4096,
		sectorSize: 512,
		backend:    &replicator{},
	}
	for addr, b := range backends {
		m := modes[addr]
		c.replicas = append(c.replicas, types.Replica{Address: addr, Mode: m})
		c.backend.AddBackend(addr, b, m)
	}
	return c
}

func TestControllerSyncAllReplicasAndSingleRWReplicaFailure(t *testing.T) {
	b1 := &fakeSyncBackend{supportsSync: true}
	b2 := &fakeSyncBackend{supportsSync: true}
	b3 := &fakeSyncBackend{supportsSync: true}
	c := newTestControllerWithBackends(
		map[string]*fakeSyncBackend{"r1": b1, "r2": b2, "r3": b3},
		map[string]types.Mode{"r1": types.RW, "r2": types.RW, "r3": types.RW},
	)

	if !c.SupportsSync() {
		t.Fatalf("expected Controller.SupportsSync() == true when all replicas support sync")
	}
	if err := c.Sync(); err != nil {
		t.Fatalf("expected Sync to succeed across 3 healthy replicas, got %v", err)
	}
	for name, b := range map[string]*fakeSyncBackend{"r1": b1, "r2": b2, "r3": b3} {
		if got := b.syncCalls.Load(); got != 1 {
			t.Fatalf("replica %s expected 1 sync call, got %d", name, got)
		}
	}

	// Inject a flush failure on one RW replica (r2): must mark r2 ERR AND return error (not success).
	b2.syncErr = errors.New("disk fsync failed on r2")
	if err := c.Sync(); err == nil {
		t.Fatalf("expected Sync error when RW replica r2 fails flush; must not report success")
	}

	modes := map[string]types.Mode{}
	for _, r := range c.ListReplicas() {
		modes[r.Address] = r.Mode
	}
	if modes["r2"] != types.ERR {
		t.Fatalf("expected failing replica r2 to be marked ERR, got %v", modes["r2"])
	}
	if modes["r1"] != types.RW || modes["r3"] != types.RW {
		t.Fatalf("expected surviving replicas r1,r3 to stay RW, got %+v", modes)
	}

	// Next Sync only targets surviving RW replicas r1 and r3 and succeeds.
	if err := c.Sync(); err != nil {
		t.Fatalf("expected subsequent Sync on surviving RW replicas to succeed, got %v", err)
	}
	if b2.syncCalls.Load() != 2 {
		t.Fatalf("expected ERR replica r2 not to receive Sync after being marked ERR, got %d calls", b2.syncCalls.Load())
	}
	if b1.syncCalls.Load() != 3 || b3.syncCalls.Load() != 3 {
		t.Fatalf("expected surviving replicas r1,r3 to have 3 sync calls, got r1=%d r3=%d", b1.syncCalls.Load(), b3.syncCalls.Load())
	}
}

func TestControllerSyncWOReplicaFailureDoesNotFailHealthyRW(t *testing.T) {
	b1 := &fakeSyncBackend{supportsSync: true}
	b2 := &fakeSyncBackend{supportsSync: true, syncErr: errors.New("wo replica disconnect")}
	c := newTestControllerWithBackends(
		map[string]*fakeSyncBackend{"r1": b1, "r2": b2},
		map[string]types.Mode{"r1": types.RW, "r2": types.WO},
	)

	if err := c.Sync(); err != nil {
		t.Fatalf("expected WO replica Sync failure not to fail healthy RW flush, got %v", err)
	}
	for _, r := range c.ListReplicas() {
		if r.Address == "r2" && r.Mode != types.ERR {
			t.Fatalf("expected failing WO replica r2 to be marked ERR, got %v", r.Mode)
		}
		if r.Address == "r1" && r.Mode != types.RW {
			t.Fatalf("expected healthy RW replica r1 to stay RW, got %v", r.Mode)
		}
	}
}

func TestControllerMixedReplicaCapabilities(t *testing.T) {
	b1 := &fakeSyncBackend{supportsSync: true}
	b2 := &fakeSyncBackend{supportsSync: false}
	c := newTestControllerWithBackends(
		map[string]*fakeSyncBackend{"r1": b1, "r2": b2},
		map[string]types.Mode{"r1": types.RW, "r2": types.RW},
	)
	if c.SupportsSync() {
		t.Fatalf("expected SupportsSync() == false when any active replica lacks Sync support")
	}

	// Volume with writeCacheSyncEnabled must reject adding an old replica without Sync support.
	c2 := newTestControllerWithBackends(
		map[string]*fakeSyncBackend{"r1": &fakeSyncBackend{supportsSync: true}},
		map[string]types.Mode{"r1": types.RW},
	)
	c2.writeCacheSyncEnabled = true
	if err := c2.addReplicaNoLock(&fakeSyncBackend{supportsSync: false}, "r-old", false, types.WO); err == nil {
		t.Fatalf("expected addReplicaNoLock to reject non-sync-capable replica when WCE=1 is active")
	}

	// SupportsSync must not acquire Controller.RLock because startFrontend calls
	// frontend.Startup(c) (and tgtd pings over the socket) while Controller.Lock is held.
	c2.Lock()
	got := c2.SupportsSync()
	c2.Unlock()
	if !got {
		t.Fatalf("expected SupportsSync() == true while Controller.Lock is held")
	}
}
