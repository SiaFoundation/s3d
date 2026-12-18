package sia

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/SiaFoundation/s3d/sia/objects"
	sdk "go.sia.tech/siastorage"
	"go.uber.org/zap"
)

const (
	uploadInterval = time.Minute

	// DefaultUploadWastePct is the maximum percentage of wasted space that is
	// tolerated before an object is uploaded. Objects whose upload would waste
	// more than this percentage are written to disk and batched together with
	// other small objects to fill slabs efficiently.
	DefaultUploadWastePct = 0.1

	// DefaultMaxGroupSize is the maximum total size of a single upload
	// group. Objects are batched together until this limit is reached.
	DefaultMaxGroupSize = 1 << 30 // 1 GiB

	// pinDeadline is how long after a packed upload completes the data on
	// Sia is guaranteed to remain available before it must be pinned. If
	// pinning has not succeeded by this deadline, the upload is considered
	// expired and the object will need to be re-uploaded.
	pinDeadline = 24 * time.Hour

	// DefaultUploadThreads is the default number of object groups uploaded
	// to Sia concurrently by the background upload loop.
	DefaultUploadThreads = 4

	// DefaultUploadDeadline is how long after a pending object was last
	// modified its group is uploaded regardless of wasted space.
	DefaultUploadDeadline = 24 * time.Hour
)

// PackedUpload defines the interface for a packed upload.
type PackedUpload interface {
	Add(r io.Reader) (int64, error)
	Length() int64
	Remaining() int64
	Finalize() ([]*sdk.Object, error)
	Close() error
}

type (
	// uploadGroup groups objects that will be uploaded together
	// in a single packed upload.
	uploadGroup struct {
		slabSize       int64
		maxGroupSize   int64
		uploadWastePct float64

		objects   []objects.ObjectForUpload
		totalSize int64
	}
)

func (p *uploadGroup) remainingSpace() int64 {
	if p.totalSize == 0 {
		return p.slabSize
	}
	remainder := p.totalSize % p.slabSize
	if remainder == 0 {
		return 0
	}
	return p.slabSize - remainder
}

func (p *uploadGroup) wastePct() float64 {
	if p.totalSize == 0 {
		return 1
	}
	remainder := p.totalSize % p.slabSize
	if remainder == 0 {
		return 0
	}
	waste := p.slabSize - remainder
	return float64(waste) / float64(p.totalSize+waste)
}

func (p *uploadGroup) slabs() int64 {
	if p.totalSize == 0 {
		return 0
	}
	return (p.totalSize + p.slabSize - 1) / p.slabSize
}

func (p *uploadGroup) tryAdd(obj objects.ObjectForUpload) bool {
	newTotal := p.totalSize + obj.Length

	// don't exceed the maximum group size
	maxSize := newTotal > p.maxGroupSize

	// once we meet the waste threshold, only accept objects that fit in
	// the remaining space of the last slab or that reduce waste
	if maxSize || p.wastePct() < p.uploadWastePct {
		var newWaste float64
		if remainder := newTotal % p.slabSize; remainder != 0 {
			waste := p.slabSize - remainder
			newWaste = float64(waste) / float64(newTotal+waste)
		}
		reducesWaste := newWaste < p.wastePct()
		fitsLastSlab := obj.Length <= p.remainingSpace()
		if maxSize && !fitsLastSlab {
			// max group size exceeded and object doesn't fit in remaining space
			return false
		} else if !fitsLastSlab && !reducesWaste {
			// neither fits in remaining space nor reduces waste
			return false
		}
	}

	p.objects = append(p.objects, obj)
	p.totalSize += obj.Length
	return true
}

func (s *Sia) newUploadGroup(initial objects.ObjectForUpload) uploadGroup {
	return uploadGroup{
		slabSize:       s.uploadOptimalSize,
		maxGroupSize:   DefaultMaxGroupSize,
		uploadWastePct: s.uploadWastePct,
		objects:        []objects.ObjectForUpload{initial},
		totalSize:      initial.Length,
	}
}

func (s *Sia) needsDiskFlush(candidates []objects.ObjectForUpload) bool {
	s.diskUsageMu.Lock()
	var shortfall uint64
	for waiter, size := range s.diskShortfalls {
		if waiter.Err() == nil && (shortfall == 0 || size < shortfall) {
			shortfall = size
		}
	}
	s.diskUsageMu.Unlock()
	if shortfall == 0 {
		return false
	}

	seen := make(map[string]bool)
	for _, obj := range candidates {
		if seen[obj.Filename] {
			continue
		} else if uint64(obj.Length) >= shortfall {
			return true
		}
		seen[obj.Filename] = true
		shortfall -= uint64(obj.Length)
	}
	return false
}

func (s *Sia) prepareUploads(now time.Time, flush bool) ([]uploadGroup, error) {
	candidates, err := s.store.ObjectsForUpload()
	if err != nil {
		s.logger.Error("failed to fetch objects for upload", zap.Error(err))
		return nil, fmt.Errorf("failed to fetch objects for upload: %w", err)
	} else if len(candidates) == 0 {
		return nil, nil
	}

	var totalSize int64
	for _, obj := range candidates {
		totalSize += obj.Length
	}
	s.logger.Debug("potential objects for upload",
		zap.Int("objects", len(candidates)),
		zap.Int64("totalSize", totalSize))

	// place each object in the first group where it fits
	var groups []uploadGroup
	for _, obj := range candidates {
		var added bool
		for i := range groups {
			added = groups[i].tryAdd(obj)
			if added {
				break
			}
		}
		if !added {
			groups = append(groups, s.newUploadGroup(obj))
		}
	}

	// filter groups that meet the waste threshold or contain an object last
	// modified at or before the cutoff, unless flushing in which case every
	// pending object is uploaded regardless of padding
	filtered := groups
	if !flush && !s.needsDiskFlush(candidates) {
		cutoff := now.Add(-s.uploadDeadline)
		expired := func(obj objects.ObjectForUpload) bool {
			return !obj.LastModified.After(cutoff)
		}
		filtered = groups[:0]
		for _, g := range groups {
			if g.wastePct() < s.uploadWastePct || (s.uploadDeadline > 0 && slices.ContainsFunc(g.objects, expired)) {
				filtered = append(filtered, g)
			}
		}
	}

	for _, g := range filtered {
		s.logger.Info("created upload group",
			zap.Int("objects", len(g.objects)),
			zap.Int64("size", g.totalSize),
			zap.Int64("slabs", g.slabs()),
			zap.String("waste", fmt.Sprintf("%.2f%%", g.wastePct()*100)))
	}

	return filtered, nil
}

func (s *Sia) wakeUploadLoop() {
	select {
	case s.uploadWake <- struct{}{}:
	default:
	}
}

func (s *Sia) uploadLoop(ctx context.Context) {
	if s.uploadDisabled {
		return
	}

	t := time.NewTicker(uploadInterval)
	defer t.Stop()

	retry := diskSpacePollInterval
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-s.uploadWake:
		}

		if skipped, err := s.uploadObjects(ctx, false); skipped || err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(retry):
			}
			retry = min(2*retry, uploadInterval)
			s.diskUsageMu.Lock()
			if len(s.diskShortfalls) != 0 {
				s.wakeUploadLoop()
			}
			s.diskUsageMu.Unlock()
		} else {
			retry = diskSpacePollInterval
		}
	}
}

// FlushObjects uploads every pending object to Sia regardless of padding,
// rather than waiting for the background loop to batch them into efficiently
// packed slabs, and pins the uploaded objects so their local backup files are
// removed. It blocks until the uploads and pins complete.
func (s *Sia) FlushObjects(ctx context.Context) error {
	if _, err := s.uploadObjects(ctx, true); err != nil {
		return fmt.Errorf("failed to upload objects: %w", err)
	} else if err := ctx.Err(); err != nil {
		return err
	} else if err := s.performObjectPinning(ctx); err != nil {
		return fmt.Errorf("failed to pin objects after flush: %w", err)
	}
	return nil
}

func (s *Sia) uploadObjects(ctx context.Context, flush bool) (skipped bool, _ error) { //nolint:revive
	// serialize upload cycles so a manual flush and the background loop don't
	// pick up the same objects and waste work uploading them twice
	s.uploadMu.Lock()
	defer s.uploadMu.Unlock()

	// fetch and prepare objects for upload
	groups, err := s.prepareUploads(time.Now(), flush)
	if err != nil {
		return false, err
	} else if len(groups) == 0 {
		s.logger.Debug("not enough objects for upload")
		return false, nil
	}
	s.logger.Debug("found enough objects for upload",
		zap.Int("groups", len(groups)))

	// fetch the remaining storage
	remaining := uint64(math.MaxUint64)
	if account, err := s.sdk.Account(ctx); isCancelled(ctx, err) {
		return false, ctx.Err()
	} else if err != nil {
		s.logger.Warn("failed to fetch account info, proceeding without remaining storage check", zap.Error(err))
	} else {
		remaining = account.RemainingStorage
	}

	var wg sync.WaitGroup
	uploadsCh := make(chan uploadGroup, s.uploadThreads)

	// start upload workers
	errs := make([]error, s.uploadThreads)
	for i := range s.uploadThreads {
		wg.Go(func() {
			for g := range uploadsCh {
				// drain the groups queued before the cancellation
				if ctx.Err() != nil {
					continue
				}
				s.logger.Info("uploading object group",
					zap.Int64("size", g.totalSize),
					zap.Int64("slabs", g.slabs()),
					zap.String("waste", fmt.Sprintf("%.2f%%", g.wastePct()*100)),
					zap.Int("n", len(g.objects)),
				)

				if err := s.uploadObjectGroup(ctx, g); err != nil {
					errs[i] = errors.Join(errs[i], err)
				}
			}
		})
	}

	// send uploads to workers, skip groups that exceed the remaining
	// storage space to avoid failed pin attempts after upload
	var skippedGroups int
	var skippedSize int64
dispatch:
	for _, g := range groups {
		if uint64(g.totalSize) > remaining {
			skippedGroups++
			skippedSize += g.totalSize
			continue
		}
		remaining -= uint64(g.totalSize)
		select {
		case <-ctx.Done():
			break dispatch
		case uploadsCh <- g:
		}
	}
	close(uploadsCh)

	if skippedGroups > 0 {
		s.logger.Warn("insufficient remaining storage, skipped upload groups",
			zap.Int("groups", skippedGroups),
			zap.Int64("skippedSize", skippedSize),
			zap.Uint64("remainingStorage", remaining))
	}

	wg.Wait()

	// interrupted groups leave the cancellation to be reported once here
	return skippedGroups > 0, errors.Join(append(errs, ctx.Err())...)
}

// UploadStats returns statistics about the background upload pipeline.
func (s *Sia) UploadStats(_ context.Context) (s3.UploadStats, error) {
	stats, err := s.store.UploadStats()
	if err != nil {
		return s3.UploadStats{}, err
	}
	stats.FailedUploads = s.failedUploads.Load()
	stats.BufferUsed, stats.BufferLimit = s.bufferUsage()
	stats.Transfer = s.transfer.snapshot()
	return stats, nil
}

// uploadInterrupted returns the failures of the objects before a group's
// cancelled upload. A cancelled add closes the packed upload, so the rest of
// the group is left pending for a later cycle rather than failed against it.
func (s *Sia) uploadInterrupted(group uploadGroup, errs []error) error {
	s.logger.Debug("upload interrupted",
		zap.Int("objects", len(group.objects)),
		zap.Int64("size", group.totalSize))
	return errors.Join(errs...)
}

// openPendingObject opens the pending upload file, or the part files, of an
// object queued for upload.
func (s *Sia) openPendingObject(obj objects.ObjectForUpload) (io.ReadCloser, error) {
	if !obj.Multipart {
		return s.openUpload(&obj.Filename, false, nil, nil)
	}
	parts, err := s.store.ObjectPartsByName(obj.BucketID, obj.Name, obj.VersionID)
	if err != nil {
		return nil, fmt.Errorf("failed to get object parts: %w", err)
	}
	return s.openUpload(&obj.Filename, true, parts, nil)
}

func (s *Sia) uploadNoLongerPending(obj objects.ObjectForUpload) bool {
	current, err := s.store.GetObject(obj.BucketID, obj.Name, s3.SpecificVersion(obj.VersionID), nil)
	if err != nil {
		return errors.Is(err, s3errs.ErrNoSuchBucket) || errors.Is(err, s3errs.ErrNoSuchVersion)
	}
	return current.SiaObject != nil || current.FileName == nil || *current.FileName != obj.Filename
}

// uploadObjectGroup uploads a group of objects and queues them for pinning.
// A cancelled upload is not an error, uploadObjects reports the cancellation.
func (s *Sia) uploadObjectGroup(ctx context.Context, group uploadGroup) error {
	upload, err := s.sdk.UploadPacked(ctx, sdk.WithUploadProgress(s.shardProgress))
	if isCancelled(ctx, err) {
		return nil
	} else if err != nil {
		s.logger.Error("failed to create packed upload", zap.Error(err))
		return fmt.Errorf("failed to create packed upload: %w", err)
	}
	// closing an unfinalized upload abandons it, its objects stay pending and
	// the prune loop releases any slabs it pinned
	defer upload.Close()

	active := s.transfer.beginUpload(group)
	defer s.transfer.endUpload(active)

	var objIdx []int
	var errs []error
	for i, obj := range group.objects {
		if ctx.Err() != nil {
			return s.uploadInterrupted(group, errs)
		}
		rc, err := s.openPendingObject(obj)
		if err != nil {
			if s.uploadNoLongerPending(obj) {
				continue
			}
			s.failedUploads.Add(1)
			s.logger.Error("failed to open upload",
				zap.String("bucket", obj.Bucket),
				zap.String("name", obj.Name),
				zap.String("filename", obj.Filename),
				zap.Error(err))
			errs = append(errs, fmt.Errorf("failed to open upload for %s/%s: %w", obj.Bucket, obj.Name, err))
			continue
		}
		n, err := upload.Add(s.transfer.trackUpload(rc, active))
		if isCancelled(ctx, err) {
			rc.Close()
			return s.uploadInterrupted(group, errs)
		} else if err != nil {
			s.failedUploads.Add(1)
			s.logger.Error("failed to add object to upload",
				zap.String("bucket", obj.Bucket),
				zap.String("name", obj.Name),
				zap.String("filename", obj.Filename),
				zap.Error(err))
			rc.Close()
			errs = append(errs, fmt.Errorf("failed to add %s/%s to upload: %w", obj.Bucket, obj.Name, err))
			continue
		} else if n != obj.Length {
			s.failedUploads.Add(1)
			s.logger.Warn("unexpected number of bytes added to upload",
				zap.String("bucket", obj.Bucket),
				zap.String("name", obj.Name),
				zap.String("filename", obj.Filename),
				zap.Int64("expected", obj.Length),
				zap.Int64("got", n))
			rc.Close()
			return fmt.Errorf("upload short write for %s/%s: expected %d bytes, got %d", obj.Bucket, obj.Name, obj.Length, n)
		}
		rc.Close()
		objIdx = append(objIdx, i)
	}

	if len(objIdx) == 0 {
		return errors.Join(errs...)
	}

	// finalize upload
	active.finalize()
	results, err := upload.Finalize()
	if isCancelled(ctx, err) {
		return s.uploadInterrupted(group, errs)
	} else if err != nil {
		s.failedUploads.Add(int64(len(objIdx)))
		s.logger.Error("failed to finalize upload", zap.Error(err))
		return err
	} else if len(results) != len(objIdx) {
		if n := int64(len(objIdx)) - int64(len(results)); n > 0 {
			s.failedUploads.Add(n)
		}
		s.logger.Error("finalize returned unexpected number of results",
			zap.Int("expected", len(objIdx)),
			zap.Int("got", len(results)))
		return fmt.Errorf("unexpected number of results: expected %d, got %d", len(objIdx), len(results))
	}

	// record uploads in the store; the pin loop is responsible for pinning
	// them in the indexer and cleaning up the on-disk file once pinned.
	pinBefore := time.Now().Add(pinDeadline)
	var queued int
	defer func() {
		if queued > 0 {
			s.wakePinLoop()
		}
	}()

	for i := range results {
		uploadObj := group.objects[objIdx[i]]
		sealed, err := s.sdk.SealObject(results[i])
		if err != nil {
			s.failedUploads.Add(1)
			s.logger.Error("failed to seal object",
				zap.String("bucket", uploadObj.Bucket),
				zap.String("name", uploadObj.Name),
				zap.Error(err))
			errs = append(errs, fmt.Errorf("failed to seal %s/%s: %w", uploadObj.Bucket, uploadObj.Name, err))
			continue
		}
		if err := s.store.MarkObjectUploaded(uploadObj.BucketID, uploadObj.Name, uploadObj.VersionID, uploadObj.ContentMD5, sealed, pinBefore); err != nil {
			if errors.Is(err, objects.ErrObjectNotFound) {
				s.logger.Warn("object was deleted during upload, skipping",
					zap.String("bucket", uploadObj.Bucket),
					zap.String("name", uploadObj.Name))
			} else if errors.Is(err, objects.ErrObjectModified) {
				s.logger.Warn("object was modified during upload, skipping",
					zap.String("bucket", uploadObj.Bucket),
					zap.String("name", uploadObj.Name))
			} else {
				s.failedUploads.Add(1)
				s.logger.Error("failed to finalize object in store",
					zap.String("bucket", uploadObj.Bucket),
					zap.String("name", uploadObj.Name),
					zap.Error(err))
				errs = append(errs, fmt.Errorf("failed to finalize %s/%s in store: %w", uploadObj.Bucket, uploadObj.Name, err))
			}
			continue
		}

		s.logger.Debug("object uploaded to Sia, awaiting pin",
			zap.String("bucket", uploadObj.Bucket),
			zap.String("name", uploadObj.Name))
		queued++
	}
	return errors.Join(errs...)
}
