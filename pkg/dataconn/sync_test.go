package dataconn

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/longhorn/longhorn-engine/pkg/util"
)

type fakeDataProcessor struct {
	syncCalls    atomic.Int32
	syncErr      error
	supportsSync bool
}

func (f *fakeDataProcessor) ReadAt(p []byte, off int64) (int, error)       { return len(p), nil }
func (f *fakeDataProcessor) WriteAt(p []byte, off int64) (int, error)      { return len(p), nil }
func (f *fakeDataProcessor) UnmapAt(length uint32, off int64) (int, error) { return int(length), nil }
func (f *fakeDataProcessor) PingResponse() error                           { return nil }
func (f *fakeDataProcessor) SupportsSync() bool                            { return f.supportsSync }
func (f *fakeDataProcessor) Sync() error {
	f.syncCalls.Add(1)
	return f.syncErr
}

func TestSyncCapabilityAndRoundTrip(t *testing.T) {
	c1, s1 := net.Pipe()
	defer c1.Close()
	defer s1.Close()

	dp := &fakeDataProcessor{supportsSync: true}
	srv := NewServer(s1, dp)
	go func() { _ = srv.Handle() }()

	st := util.NewSharedTimeouts(2*time.Second, 2*time.Second)
	cli := NewClient([]net.Conn{c1}, st)
	defer cli.Close()

	if err := cli.Ping(); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if !cli.SupportsSync() {
		t.Fatalf("expected SupportsSync() == true after Ping to sync-capable server")
	}

	if err := cli.Sync(); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if got := dp.syncCalls.Load(); got != 1 {
		t.Fatalf("expected 1 Sync call on server, got %d", got)
	}

	dp.syncErr = errors.New("simulated fsync EIO")
	if err := cli.Sync(); err == nil {
		t.Fatalf("expected Sync error when server fails fsync")
	}
	if got := dp.syncCalls.Load(); got != 2 {
		t.Fatalf("expected 2 Sync calls on server, got %d", got)
	}
}

func TestMixedVersionOldServerNoHang(t *testing.T) {
	// Simulate an older server that replies to TypePing with Size=0
	// and ignores any unknown message type (such as TypeSync).
	c1, s1 := net.Pipe()
	defer c1.Close()
	defer s1.Close()

	sawUnexpectedSync := atomic.Bool{}
	go func() {
		w := NewWire(s1)
		for {
			msg, err := w.Read()
			if err != nil {
				return
			}
			switch msg.Type {
			case TypePing:
				msg.MagicVersion = MagicVersion
				msg.Type = TypeResponse
				msg.Size = 0
				msg.Data = nil
				_ = w.Write(msg)
			case TypeSync:
				sawUnexpectedSync.Store(true)
				// Stock server drops unknown types without replying.
			}
		}
	}()

	st := util.NewSharedTimeouts(2*time.Second, 2*time.Second)
	cli := NewClient([]net.Conn{c1}, st)
	defer cli.Close()

	if err := cli.Ping(); err != nil {
		t.Fatalf("Ping to old server failed: %v", err)
	}
	if cli.SupportsSync() {
		t.Fatalf("expected SupportsSync() == false for old server (ping Size=0)")
	}

	start := time.Now()
	err := cli.Sync()
	if err == nil {
		t.Fatalf("expected Sync() to fail against old server")
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatalf("Sync() against old server should fail immediately, took %v", time.Since(start))
	}
	if sawUnexpectedSync.Load() {
		t.Fatalf("client sent TypeSync on wire to old server that did not advertise CapSync")
	}
}
