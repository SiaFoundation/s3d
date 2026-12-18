package sia

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/SiaFoundation/s3d/sia/objects"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"lukechampine.com/frand"
)

func TestDiskSpacePoll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var free atomic.Uint64
		var reads atomic.Int64
		s := &Sia{
			diskUsageWake:    make(chan struct{}),
			diskUsageTimeout: time.Minute,
			uploadWake:       make(chan struct{}, 1),
			diskSpace: func(string) (uint64, uint64, error) {
				reads.Add(1)
				return free.Load(), diskFreeMargin + 1, nil
			},
		}
		done := make(chan error, 2)
		for range 2 {
			go func() { done <- s.addDiskUsage(t.Context(), 1, true, nil) }()
		}
		synctest.Wait()
		free.Store(diskFreeMargin + 1)
		start := time.Now()
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if time.Since(start) >= s.diskUsageTimeout || reads.Load() != 3 || len(s.uploadWake) != 0 {
			t.Fatal("unexpected poll", time.Since(start), reads.Load(), len(s.uploadWake))
		}

		s.diskUsageTimeout = time.Millisecond
		free.Store(0)
		go func() { done <- s.addDiskUsage(t.Context(), 1, true, nil) }()
		synctest.Wait()
		free.Store(diskFreeMargin + 1)
		start = time.Now()
		if err := <-done; err != nil {
			t.Fatal(err)
		} else if time.Since(start) != s.diskUsageTimeout || reads.Load() != 5 || len(s.uploadWake) != 0 {
			t.Fatal("unexpected final poll", time.Since(start), reads.Load(), len(s.uploadWake))
		}
	})
}

func TestDiskUsageOwnBytesRetry(t *testing.T) {
	s := &Sia{
		diskUsage:        12,
		diskUsageLimit:   10,
		diskUsageTimeout: time.Second,
		diskUsageWake:    make(chan struct{}),
		uploadWake:       make(chan struct{}, 1),
		diskSpace:        func(string) (uint64, uint64, error) { return diskFreeMargin + 1, diskFreeMargin + 1, nil },
	}
	var reads int
	own := func() (uint64, error) {
		reads++
		if reads == 1 {
			s.releaseDiskUsage(0)
		}
		return 12, nil
	}
	if err := s.addDiskUsage(t.Context(), 1, true, own); err != nil {
		t.Fatal(err)
	} else if reads != 2 || len(s.uploadWake) != 0 {
		t.Fatal("unexpected", reads, len(s.uploadWake))
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	own = func() (uint64, error) {
		s.releaseDiskUsage(0)
		cancel()
		return 12, nil
	}
	if err := s.addDiskUsage(ctx, 1, true, own); !errors.Is(err, context.Canceled) {
		t.Fatal("unexpected", err)
	}

	s.diskUsageTimeout = time.Millisecond
	own = func() (uint64, error) {
		s.releaseDiskUsage(0)
		return 12, nil
	}
	if err := s.addDiskUsage(t.Context(), 1, true, own); !errors.Is(err, s3errs.ErrSlowDown) {
		t.Fatal("unexpected", err)
	} else if s.diskUsage != 13 || len(s.uploadWake) != 0 {
		t.Fatal("unexpected", s.diskUsage, len(s.uploadWake))
	}

	storeErr := errors.New("store panic")
	own = func() (uint64, error) { panic(storeErr) }
	func() {
		defer func() {
			if r := recover(); r != storeErr {
				t.Fatal("unexpected panic", r)
			}
		}()
		_ = s.addDiskUsage(t.Context(), 1, true, own)
	}()

	s.diskUsageTimeout = 0
	s.diskUsageLimit = s.diskUsage + 1
	s.diskSpace = func(string) (uint64, uint64, error) { return diskFreeMargin, diskFreeMargin + 1, nil }
	if err := s.addDiskUsage(t.Context(), 1, true, own); !errors.Is(err, s3errs.ErrSlowDown) {
		t.Fatal("unexpected", err)
	}
}

func TestUploadGroup(t *testing.T) {
	p := uploadGroup{
		slabSize:       100,
		maxGroupSize:   600,
		uploadWastePct: 0.1,
	}

	// objects are accepted freely while waste is above threshold
	if !p.tryAdd(objects.ObjectForUpload{Length: 92, Name: "a"}) {
		t.Fatal("expected tryAdd to succeed")
	}

	// after threshold is met, objects that fit in the last slab are accepted
	if !p.tryAdd(objects.ObjectForUpload{Length: 5, Name: "b"}) {
		t.Fatal("expected tryAdd to succeed")
	}

	// objects that don't fit and don't reduce waste are rejected
	if p.tryAdd(objects.ObjectForUpload{Length: 50, Name: "c"}) {
		t.Fatal("expected tryAdd to fail")
	}

	// objects that don't fit but reduce waste are accepted
	if !p.tryAdd(objects.ObjectForUpload{Length: 103, Name: "d"}) {
		t.Fatal("expected tryAdd to succeed")
	}
	if p.wastePct() != 0 {
		t.Fatalf("expected 0 waste, got %f", p.wastePct())
	}

	// start a fresh group to test last slab filling and max group size
	p = uploadGroup{
		slabSize:       100,
		maxGroupSize:   600,
		uploadWastePct: 0.1,
	}

	// add an object that creates waste in the last slab
	// 550 bytes = 6 slabs, 50 bytes wasted, waste = 50/600 = 8.3%
	if !p.tryAdd(objects.ObjectForUpload{Length: 550, Name: "e"}) {
		t.Fatal("expected tryAdd to succeed")
	}
	if p.remainingSpace() != 50 {
		t.Fatalf("expected 50 remaining, got %d", p.remainingSpace())
	}

	// fill the remaining 50 bytes in the last slab
	if !p.tryAdd(objects.ObjectForUpload{Length: 50, Name: "f"}) {
		t.Fatal("expected tryAdd to succeed")
	}
	if p.wastePct() != 0 {
		t.Fatalf("expected 0 waste, got %f", p.wastePct())
	}

	// adding anything more exceeds maxGroupSize
	if p.tryAdd(objects.ObjectForUpload{Length: 1, Name: "g"}) {
		t.Fatal("expected tryAdd to fail due to max group size")
	}

	// start a fresh group with an object that exceeds maxGroupSize
	// 810 bytes with maxGroupSize=600, 90 bytes wasted in the last slab
	p = uploadGroup{
		slabSize:       100,
		maxGroupSize:   600,
		uploadWastePct: 0.1,

		objects:   []objects.ObjectForUpload{{Length: 810, Name: "h"}},
		totalSize: 810,
	}

	// small objects that fit in the last slab should be accepted
	if !p.tryAdd(objects.ObjectForUpload{Length: 40, Name: "i"}) {
		t.Fatal("expected tryAdd to succeed for object fitting last slab")
	}

	// object that does not fit in remaining space should not be accepted, even if it reduces waste
	if p.tryAdd(objects.ObjectForUpload{Length: 140, Name: "k"}) {
		t.Fatal("expected tryAdd to fail for object not fitting last slab even if it reduces waste")
	}
}

// uploadStore is a minimal Store stub for testing prepareUploads.
type uploadStore struct {
	Store
	objects []objects.ObjectForUpload
}

func (s *uploadStore) ObjectsForUpload() ([]objects.ObjectForUpload, error) {
	return s.objects, nil
}

func TestPrepareUploads(t *testing.T) {
	// "a"(92) meets the 10% waste threshold on its own, then "b"(108)
	// is accepted because it reduces waste to 0% by filling two slabs
	// exactly, "c"(42) cannot reduce waste further and remains pending
	store := &uploadStore{
		objects: []objects.ObjectForUpload{
			{Name: "a", Length: 92},
			{Name: "b", Length: 108},
			{Name: "c", Length: 42},
		},
	}
	s := Sia{
		store:             store,
		uploadOptimalSize: 100,
		uploadWastePct:    0.10,
		logger:            zaptest.NewLogger(t),
	}

	ready, err := s.prepareUploads(time.Now(), false)
	if err != nil {
		t.Fatal(err)
	}

	if len(ready) != 1 {
		t.Fatalf("expected 1 ready group, got %d", len(ready))
	}
	if ready[0].totalSize != 200 {
		t.Fatalf("expected totalSize 200, got %d", ready[0].totalSize)
	}
	if len(ready[0].objects) != 2 {
		t.Fatalf("expected 2 objects, got %d", len(ready[0].objects))
	}

	// flushing uploads every pending object regardless of padding, so the
	// "c"(42) object that was held back is now included
	flushed, err := s.prepareUploads(time.Now(), true)
	if err != nil {
		t.Fatal(err)
	}
	var flushedObjects, flushedSize int64
	for _, g := range flushed {
		flushedObjects += int64(len(g.objects))
		flushedSize += g.totalSize
	}
	if flushedObjects != 3 {
		t.Fatalf("expected 3 flushed objects, got %d", flushedObjects)
	}
	if flushedSize != 242 {
		t.Fatalf("expected flushed size 242, got %d", flushedSize)
	}
}

func TestPrepareUploadsDeadline(t *testing.T) {
	now := time.Now()

	tests := []struct {
		name     string
		deadline time.Duration
		age      time.Duration
		want     int // objects uploaded
	}{
		{"recent", DefaultUploadDeadline, DefaultUploadDeadline - time.Second, 0},
		{"expired", DefaultUploadDeadline, DefaultUploadDeadline, 2},
		{"disabled", 0, 48 * time.Hour, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// the group wastes too much space to upload on its own, so only
			// the expired object can release it
			store := &uploadStore{
				objects: []objects.ObjectForUpload{
					{Name: "recent", Length: 20, LastModified: now},
					{Name: "older", Length: 10, LastModified: now.Add(-tc.age)},
				},
			}
			s := Sia{
				store:             store,
				uploadOptimalSize: 100,
				uploadWastePct:    0.10,
				uploadDeadline:    tc.deadline,
				logger:            zaptest.NewLogger(t),
			}
			// an expired object uploads its entire group
			groups, err := s.prepareUploads(now, false)
			if err != nil {
				t.Fatal(err)
			}
			var uploaded int
			for _, g := range groups {
				uploaded += len(g.objects)
			}
			if uploaded != tc.want {
				t.Fatalf("expected %d objects to upload, got %d", tc.want, uploaded)
			}
		})
	}
}

// TestOpenAndRemoveUpload tests that openUpload acquires a lock that is
// released on ReadCloser.Close, and that removeUpload defers file deletion
// until all open readers are closed.
func TestOpenAndRemoveUpload(t *testing.T) {
	dir := t.TempDir()
	uploadsDir := filepath.Join(dir, UploadsDirectory)
	if err := os.MkdirAll(uploadsDir, 0700); err != nil {
		t.Fatal(err)
	}

	s := &Sia{
		directory:     dir,
		diskUsageWake: make(chan struct{}),
		lockedUploads: make(map[string]*lockedUpload),
		logger:        zap.NewNop(),
	}

	// write random data to an upload file
	data := frand.Bytes(256)
	fileName := "test-upload"
	filePath := filepath.Join(uploadsDir, fileName)
	if err := os.WriteFile(filePath, data, 0600); err != nil {
		t.Fatal(err)
	}

	// open the upload through the real entry point; this should acquire the lock
	rc, err := s.openUpload(&fileName, false, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	// the reader should return the file contents
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	} else if !bytes.Equal(got, data) {
		t.Fatal("read data does not match written data")
	}

	// removeUpload while the reader is open should mark deleted but not
	// remove the file from disk
	if deferred, err := s.removeUpload(filePath, 0); err != nil {
		t.Fatal(err)
	} else if !deferred {
		t.Fatal("expected the removal to be deferred")
	}
	if _, err := os.Stat(filePath); err != nil {
		t.Fatal("file should still exist on disk while reader is open:", err)
	}

	// open a second reader on the same file; the deferred deletion should
	// not fire until both are closed
	rc2, err := s.openUpload(&fileName, false, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	// closing the first reader should not remove the file yet because the
	// second reader is still open
	if err := rc.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filePath); err != nil {
		t.Fatal("file should still exist on disk while second reader is open:", err)
	}

	// closing the second reader should trigger the deferred removal
	if err := rc2.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filePath); !os.IsNotExist(err) {
		t.Fatal("file should have been removed after all readers were closed")
	}

	// closing a reader twice should panic (matches lockUpload's double-unlock contract)
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic when closing an already-closed reader")
			}
		}()
		_ = rc2.Close()
	}()

	// verify the lockedUploads map is cleaned up
	s.lockedUploadsMu.Lock()
	if _, ok := s.lockedUploads[filePath]; ok {
		t.Fatal("lockedUploads entry should have been cleaned up")
	}
	s.lockedUploadsMu.Unlock()

	// removing a file without any open reader should delete it immediately
	fileName2 := "test-upload-2"
	filePath2 := filepath.Join(uploadsDir, fileName2)
	if err := os.WriteFile(filePath2, data, 0600); err != nil {
		t.Fatal(err)
	}
	if deferred, err := s.removeUpload(filePath2, 0); err != nil {
		t.Fatal(err)
	} else if deferred {
		t.Fatal("expected the removal to happen immediately")
	}
	if _, err := os.Stat(filePath2); !os.IsNotExist(err) {
		t.Fatal("file should have been removed immediately when no reader is open")
	}
}
