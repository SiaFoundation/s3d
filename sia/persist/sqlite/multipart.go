package sqlite

import (
	"bytes"
	"crypto/md5"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/SiaFoundation/s3d/s3"
	"github.com/SiaFoundation/s3d/s3/s3errs"
	"github.com/SiaFoundation/s3d/sia/objects"
)

// CreateMultipartUpload persists metadata for a new multipart upload.
func (s *Store) CreateMultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID, meta map[string]string, tags s3.TagSet, lock *s3.ObjectLockState, checksum objects.MultipartChecksum) error {
	if meta == nil {
		meta = make(map[string]string) // force '{}' instead of 'null' in JSON
	}

	return s.transaction(func(tx *txn) error {
		bid, status, err := bucketIDAndVersioning(tx, bucket)
		if err != nil {
			return err
		}

		if lock != nil {
			enabled, err := bucketObjectLockEnabled(tx, bid)
			if err != nil {
				return err
			} else if !enabled {
				return errObjectLockNotEnabled
			}
		}
		stored := objectLockColumns(lock)

		if _, err := tx.Exec(`
				INSERT INTO multipart_uploads (upload_id, bucket_id, name, metadata, created_at, object_lock_mode, object_lock_retain_until, object_lock_legal_hold, checksum_algorithm, checksum_type, versioning_enabled)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
			`, sqlUploadID(uploadID), bid, name, sqlMetaJSON(meta), sqlTime(time.Now()), stored.Mode, stored.RetainUntil, stored.LegalHold, string(checksum.Algorithm), string(checksum.Type), status == s3.VersioningStatusEnabled); err != nil {
			return fmt.Errorf("failed to insert multipart upload: %w", err)
		}
		if err := insertTags(tx, `INSERT INTO multipart_upload_tags (upload_id, position, tag_key, tag_value) VALUES ($1, $2, $3, $4)`,
			tags, sqlUploadID(uploadID)); err != nil {
			return fmt.Errorf("failed to insert multipart upload tags: %w", err)
		}
		return incrementStat(tx, statMultipartUploads, 1)
	})
}

// CompleteMultipartUpload finalizes a multipart upload by creating the object
// and transferring parts from the upload to the object. If the overwritten
// object's ID has no remaining references, it is inserted into the
// orphaned_objects table. If the overwrite leaves a previously pending file
// unreferenced, its filename is returned so the caller can remove it from disk.
// Uploaded parts the completion does not name are dropped from the upload and
// returned so the caller can remove them from disk as well.
func (s *Store) CompleteMultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID, parts []objects.Part, checksum *s3.ObjectChecksum, preconditions s3.ObjectPreconditions) (versionID string, orphan objects.OrphanedFile, dropped []objects.Part, _ error) {
	err := s.transaction(func(tx *txn) error {
		versionID, orphan, dropped = "", objects.OrphanedFile{}, nil // reset per attempt
		bid, status, err := bucketIDAndVersioning(tx, bucket)
		if err != nil {
			return err
		}

		var exists bool
		err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = $1 AND bucket_id = $2 AND name = $3)`,
			sqlUploadID(uploadID), bid, name).Scan(&exists)
		if err != nil {
			return err
		}
		if !exists {
			return s3errs.ErrNoSuchUpload
		}
		if err := checkWritePreconditions(tx, bid, name, preconditions); err != nil {
			return err
		}

		// validate parts exist
		if len(parts) == 0 {
			return errors.New("cannot complete multipart upload with no parts")
		}
		uploaded, err := uploadParts(tx, uploadID)
		if err != nil {
			return err
		}
		rows := make(map[int]objects.Part, len(uploaded))
		for _, row := range uploaded {
			rows[row.PartNumber] = row
		}
		md5Hash := md5.New()
		var contentLength int64
		consecutive := true
		for i, part := range parts {
			consecutive = consecutive && part.PartNumber == i+1
			row, ok := rows[part.PartNumber]
			if !ok {
				return s3errs.ErrInvalidPart
			} else if row.Filename != part.Filename || row.ContentMD5 != part.ContentMD5 || row.Size != part.Size || !bytes.Equal(row.Checksum, part.Checksum) {
				return s3errs.ErrInvalidPart
			} else if i < len(parts)-1 && row.Size < s3.MinUploadPartSize {
				return s3errs.ErrEntityTooSmall
			}
			delete(rows, part.PartNumber)
			md5Hash.Write(row.ContentMD5[:])
			contentLength += row.Size
		}

		// what the completion does not name leaves with the upload
		for _, row := range uploaded {
			if _, ok := rows[row.PartNumber]; ok {
				dropped = append(dropped, row)
			}
		}

		var contentMD5 [16]byte
		copy(contentMD5[:], md5Hash.Sum(nil))

		var meta map[string]string
		var stored objectLock
		var versioningEnabled sql.NullBool
		if err := tx.QueryRow(`SELECT metadata, object_lock_mode, object_lock_retain_until, object_lock_legal_hold, versioning_enabled FROM multipart_uploads WHERE upload_id = $1`,
			sqlUploadID(uploadID)).Scan((*sqlMetaJSON)(&meta), &stored.Mode, &stored.RetainUntil, &stored.LegalHold, &versioningEnabled); err != nil {
			return err
		}
		tags, err := queryTags(tx, `SELECT tag_key, tag_value FROM multipart_upload_tags WHERE upload_id = $1 ORDER BY position`, sqlUploadID(uploadID))
		if err != nil {
			return err
		}
		lock, err := effectiveObjectLock(tx, bid, storedObjectLock(stored))
		if err != nil {
			return err
		}
		if checksum != nil {
			checksum.StoreInMeta(meta)
		}
		filename := uploadID.String()
		res, err := putObject(tx, bid, name, status, contentMD5, meta, tags, contentLength, int32(len(parts)), &filename, nil, lock)
		if err != nil {
			return err
		}

		// an upload initiated before the column existed or completed with a
		// gap in its part numbers is not addressable by GetPart
		if versioningEnabled.Valid && consecutive {
			if _, err := tx.Exec(`UPDATE objects SET upload_id = $1, upload_versioning_enabled = $2 WHERE bucket_id = $3 AND name = $4 AND version_id = $5`,
				sqlUploadID(uploadID), versioningEnabled.Bool, bid, name, res.dbVersionID); err != nil {
				return err
			}
		}

		insertPart, err := tx.Prepare(`
			INSERT INTO object_parts (bucket_id, name, version_id, part_number, filename, content_md5, content_length, offset, checksum)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`)
		if err != nil {
			return err
		}
		defer insertPart.Close()

		var offset int64
		for _, part := range parts {
			if _, err := insertPart.Exec(bid, name, res.dbVersionID, part.PartNumber, part.Filename, sqlMD5(part.ContentMD5), part.Size, offset, part.Checksum); err != nil {
				return err
			}
			offset += part.Size
		}

		// delete the multipart upload
		if _, err := tx.Exec(`DELETE FROM multipart_uploads WHERE upload_id = $1`, sqlUploadID(uploadID)); err != nil {
			return err
		}
		if err := incrementStat(tx, statMultipartUploads, -1); err != nil {
			return err
		}

		versionID, orphan = res.reportVersionID, res.orphanFile
		return nil
	})
	return versionID, orphan, dropped, err
}

// uploadParts returns the upload's parts in ascending part number order.
func uploadParts(tx *txn, uploadID s3.UploadID) ([]objects.Part, error) {
	rows, err := tx.Query(`
		SELECT part_number, filename, content_md5, content_length, checksum
		FROM multipart_parts
		WHERE upload_id = $1
		ORDER BY part_number ASC`, sqlUploadID(uploadID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var parts []objects.Part
	for rows.Next() {
		var part objects.Part
		if err := rows.Scan(&part.PartNumber, &part.Filename, (*sqlMD5)(&part.ContentMD5), &part.Size, &part.Checksum); err != nil {
			return nil, err
		}
		parts = append(parts, part)
	}
	return parts, rows.Err()
}

// AbortMultipartUpload removes a multipart upload from the store and returns
// the total size of all parts that were removed.
func (s *Store) AbortMultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID) (size int64, _ error) {
	err := s.transaction(func(tx *txn) error {
		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}

		err = tx.QueryRow(`SELECT COALESCE(SUM(content_length), 0) FROM multipart_parts WHERE upload_id = $1`,
			sqlUploadID(uploadID)).Scan(&size)
		if err != nil {
			return err
		}

		res, err := tx.Exec(`DELETE FROM multipart_uploads WHERE upload_id = $1 AND bucket_id = $2 AND name = $3`,
			sqlUploadID(uploadID), bid, name)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return s3errs.ErrNoSuchUpload
		}
		return incrementStat(tx, statMultipartUploads, -1)
	})
	return size, err
}

// AddMultipartPart adds metadata for a multipart part to the store. It returns
// the previous part's filename and content length if a part with the same
// number already existed.
func (s *Store) AddMultipartPart(bucket s3.BucketID, name string, uploadID s3.UploadID, filename string, partNumber int, contentMD5 [16]byte, contentLength int64, checksum []byte) (prev string, size int64, _ error) {
	if err := s.transaction(func(tx *txn) error {
		prev = "" // reset per transaction attempt

		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}

		var exists bool
		err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = $1 AND bucket_id = $2 AND name = $3)`,
			sqlUploadID(uploadID), bid, name).Scan(&exists)
		if err != nil {
			return err
		}
		if !exists {
			return s3errs.ErrNoSuchUpload
		}

		err = tx.QueryRow(`SELECT filename, content_length FROM multipart_parts WHERE upload_id = $1 AND part_number = $2`,
			sqlUploadID(uploadID), partNumber).Scan(&prev, &size)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		_, err = tx.Exec(`
			INSERT INTO multipart_parts (upload_id, part_number, filename, content_md5, content_length, created_at, checksum)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT(upload_id, part_number) DO UPDATE SET
				filename      = EXCLUDED.filename,
				content_md5    = EXCLUDED.content_md5,
				content_length = EXCLUDED.content_length,
				created_at     = EXCLUDED.created_at,
				checksum       = EXCLUDED.checksum
		`, sqlUploadID(uploadID), partNumber, filename, sqlMD5(contentMD5), contentLength, sqlTime(time.Now()), checksum)
		return err
	}); err != nil {
		return "", 0, err
	}
	return prev, size, nil
}

// MultipartUpload returns the upload a multipart upload ID addresses, or the
// version it completed into.
func (s *Store) MultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID) (*objects.MultipartUpload, error) {
	var upload objects.MultipartUpload
	err := s.readTransaction(func(tx *txn) error {
		upload = objects.MultipartUpload{} // reset per attempt
		bid, status, err := bucketIDAndVersioning(tx, bucket)
		if err != nil {
			return err
		}
		return resolveUpload(tx, &upload, bid, name, uploadID, status)
	})
	if err != nil {
		return nil, err
	}
	return &upload, nil
}

// GetPart returns the part a multipart upload ID and part number address, from
// the active upload or from the version it completed into.
func (s *Store) GetPart(bucket s3.BucketID, name string, uploadID s3.UploadID, partNumber int) (*objects.MultipartPart, error) {
	var part objects.MultipartPart
	err := s.readTransaction(func(tx *txn) error {
		part = objects.MultipartPart{} // reset per attempt
		bid, status, err := bucketIDAndVersioning(tx, bucket)
		if err != nil {
			return err
		} else if err := resolveUpload(tx, &part.MultipartUpload, bid, name, uploadID, status); err != nil {
			return err
		}

		if part.Completed {
			err = tx.QueryRow(`SELECT part_number, filename, content_md5, content_length, offset, checksum FROM object_parts WHERE bucket_id = $1 AND name = $2 AND version_id = $3 AND part_number = $4`,
				bid, name, part.VersionID, partNumber).Scan(&part.PartNumber, &part.Filename, (*sqlMD5)(&part.ContentMD5), &part.Size, &part.Offset, &part.Checksum)
		} else {
			err = tx.QueryRow(`SELECT part_number, filename, content_md5, content_length, checksum FROM multipart_parts WHERE upload_id = $1 AND part_number = $2`,
				sqlUploadID(uploadID), partNumber).Scan(&part.PartNumber, &part.Filename, (*sqlMD5)(&part.ContentMD5), &part.Size, &part.Checksum)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return s3errs.ErrNoSuchPart
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return &part, nil
}

// resolveUpload fills upload from the active multipart upload the ID addresses,
// or from the version it completed into.
func resolveUpload(tx *txn, upload *objects.MultipartUpload, bid int64, name string, uploadID s3.UploadID, status string) error {
	var enabled sql.NullBool
	err := tx.QueryRow(`SELECT versioning_enabled, checksum_algorithm FROM multipart_uploads WHERE upload_id = $1 AND bucket_id = $2 AND name = $3`,
		sqlUploadID(uploadID), bid, name).Scan(&enabled, &upload.ChecksumAlgorithm)
	if err == nil {
		// an upload initiated before the column existed is not addressable
		if !enabled.Valid {
			return s3errs.ErrNoSuchUpload
		}
		directory := uploadID.String()
		upload.Directory = &directory
		upload.VersioningEnabled = enabled.Bool
		upload.Tags, err = queryTags(tx, `SELECT tag_key, tag_value FROM multipart_upload_tags WHERE upload_id = $1 ORDER BY position`, sqlUploadID(uploadID))
		return err
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	var meta map[string]string
	var objectID sql.Null[sqlHash256]
	err = tx.QueryRow(`SELECT version_id, upload_versioning_enabled, filename, sia_object_id, metadata FROM objects WHERE upload_id = $1 AND bucket_id = $2 AND name = $3`,
		sqlUploadID(uploadID), bid, name).Scan(&upload.VersionID, &enabled, &upload.Directory, &objectID, (*sqlMetaJSON)(&meta))
	if errors.Is(err, sql.ErrNoRows) {
		return s3errs.ErrNoSuchUpload
	} else if err != nil {
		return err
	}
	upload.Completed = true
	upload.Versioned = status != ""
	// the bucket may have been suspended or enabled since, so the read the
	// upload requires comes from its own initiation state
	upload.VersioningEnabled = enabled.Bool
	if checksum := s3.ObjectChecksumFromMeta(meta); checksum != nil {
		upload.ChecksumAlgorithm = checksum.Algorithm
	}
	if upload.Tags, err = objectTags(tx, bid, name, upload.VersionID); err != nil {
		return err
	}
	upload.SiaObject, err = loadSiaObject(tx, objectID)
	return err
}

// HasMultipartUpload checks if a multipart upload exists and reports whether
// any parts have been uploaded for it.
func (s *Store) HasMultipartUpload(bucket s3.BucketID, name string, uploadID s3.UploadID) (hasParts bool, err error) {
	err = s.readTransaction(func(tx *txn) error {
		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}

		var exists bool
		err = tx.QueryRow(`
			SELECT EXISTS(SELECT 1 FROM multipart_uploads WHERE upload_id = $1 AND bucket_id = $2 AND name = $3),
			       EXISTS(SELECT 1 FROM multipart_parts WHERE upload_id = $1)
		`, sqlUploadID(uploadID), bid, name).Scan(&exists, &hasParts)
		if err != nil {
			return err
		}
		if !exists {
			return s3errs.ErrNoSuchUpload
		}
		return nil
	})
	return
}

// MultipartParts returns the additional checksum the specified multipart
// upload was created with and its parts.
func (s *Store) MultipartParts(bucket s3.BucketID, name string, uploadID s3.UploadID) (checksum objects.MultipartChecksum, parts []objects.Part, _ error) {
	if err := s.readTransaction(func(tx *txn) error {
		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}
		checksum, err = uploadChecksum(tx, bid, name, uploadID)
		if err != nil {
			return err
		}
		parts, err = uploadParts(tx, uploadID)
		return err
	}); err != nil {
		return objects.MultipartChecksum{}, nil, err
	}
	return checksum, parts, nil
}

// MultipartUploadChecksum returns the additional checksum the upload was
// created with, zero when it carries none.
func (s *Store) MultipartUploadChecksum(bucket s3.BucketID, name string, uploadID s3.UploadID) (checksum objects.MultipartChecksum, _ error) {
	err := s.readTransaction(func(tx *txn) error {
		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}
		checksum, err = uploadChecksum(tx, bid, name, uploadID)
		return err
	})
	if err != nil {
		return objects.MultipartChecksum{}, err
	}
	return checksum, nil
}

// ListParts lists uploaded parts for a multipart upload.
func (s *Store) ListParts(bucket s3.BucketID, name string, uploadID s3.UploadID, partNumberMarker int, maxParts int64) (*s3.ListPartsResult, error) {
	res := &s3.ListPartsResult{
		Parts: make([]s3.UploadPart, 0, maxParts),
	}

	if err := s.readTransaction(func(tx *txn) error {
		res.Parts = res.Parts[:0] // reuse same slice if transaction retries
		res.IsTruncated = false
		res.NextPartNumberMarker = ""

		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}

		checksum, err := uploadChecksum(tx, bid, name, uploadID)
		if err != nil {
			return err
		}
		res.ChecksumAlgorithm, res.ChecksumType = checksum.Algorithm, checksum.Type

		rows, err := tx.Query(`
			SELECT part_number, content_length, content_md5, created_at, checksum
			FROM multipart_parts
			WHERE upload_id = $1 AND part_number > $2
			ORDER BY part_number ASC
			LIMIT $3
		`, sqlUploadID(uploadID), partNumberMarker, maxParts+1)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			if len(res.Parts) >= int(maxParts) {
				res.IsTruncated = true
				res.NextPartNumberMarker = strconv.Itoa(res.Parts[len(res.Parts)-1].PartNumber)
				break
			}

			var p s3.UploadPart
			if err := rows.Scan(&p.PartNumber, &p.Size, (*sqlMD5)(&p.ContentMD5), (*sqlTime)(&p.LastModified), &p.Checksum); err != nil {
				return err
			}
			res.Parts = append(res.Parts, p)
		}

		return rows.Err()
	}); err != nil {
		return nil, err
	}

	return res, nil
}

// ListMultipartUploads lists all multipart uploads for the given bucket and
// filters.
func (s *Store) ListMultipartUploads(bucket s3.BucketID, prefix s3.Prefix, page s3.ListMultipartUploadsPage) (_ *s3.ListMultipartUploadsResult, err error) {
	// parse upload ID marker
	var uploadIDMarker s3.UploadID
	if page.UploadIDMarker != "" {
		uploadIDMarker, err = s3.ParseUploadID(page.UploadIDMarker)
		if err != nil {
			return nil, s3errs.ErrInvalidArgument
		}
	}

	// adjust marker if it falls inside a common prefix
	keyMarker := page.KeyMarker
	if adjustedKey, resetUploadID := adjustMarkerForCommonPrefix(prefix, keyMarker); resetUploadID {
		keyMarker = adjustedKey
		uploadIDMarker = [16]byte{}
	}

	// ignore upload ID marker if no key marker is set
	if keyMarker == "" {
		uploadIDMarker = [16]byte{}
	}

	// without a delimiter we can fetch all results in a single query since we
	// won't need to skip over common prefixes
	batchLimit := int64(100)
	if !prefix.HasDelimiter {
		batchLimit = page.MaxUploads + 1
	}

	res := &s3.ListMultipartUploadsResult{
		Uploads:        make([]s3.MultipartUploadInfo, 0, page.MaxUploads),
		CommonPrefixes: make([]string, 0, page.MaxUploads),
	}

	err = s.readTransaction(func(tx *txn) error {
		res.Uploads = res.Uploads[:0]               // reuse same slice if transaction retries
		res.CommonPrefixes = res.CommonPrefixes[:0] // reuse same slice if transaction retries
		res.IsTruncated = false                     // reset per transaction attempt
		res.NextKeyMarker = ""                      // reset per transaction attempt
		res.NextUploadIDMarker = ""                 // reset per transaction attempt

		bid, err := existingBucketID(tx, bucket)
		if err != nil {
			return err
		}

		currentKeyMarker := keyMarker
		currentUploadIDMarker := uploadIDMarker

		for !res.IsTruncated {
			query, args := buildUploadsQuery(bid, prefix.Prefix, currentKeyMarker, currentUploadIDMarker, batchLimit)
			rows, err := tx.Query(query, args...)
			if err != nil {
				return err
			}

			var lastMatchedPrefix string
			var foundRow bool
			for rows.Next() {
				foundRow = true
				var upload s3.MultipartUploadInfo
				if err := rows.Scan(&upload.Key, (*sqlUploadID)(&upload.UploadID), (*sqlTime)(&upload.Initiated)); err != nil {
					rows.Close()
					return err
				}

				commonPrefix := prefix.CommonPrefix(upload.Key)
				if commonPrefix != "" && commonPrefix != lastMatchedPrefix {
					res.CommonPrefixes = append(res.CommonPrefixes, commonPrefix)
					lastMatchedPrefix = commonPrefix
					currentKeyMarker = commonPrefix + "\xFF"
					currentUploadIDMarker = [16]byte{}

					if len(res.Uploads)+len(res.CommonPrefixes) >= int(page.MaxUploads) {
						res.IsTruncated = true
						res.NextKeyMarker = currentKeyMarker
						res.NextUploadIDMarker = currentUploadIDMarker.String()
						break
					}
					continue
				} else if commonPrefix == "" {
					res.Uploads = append(res.Uploads, upload)
					currentKeyMarker = upload.Key
					currentUploadIDMarker = upload.UploadID

					if len(res.Uploads)+len(res.CommonPrefixes) >= int(page.MaxUploads) {
						res.IsTruncated = true
						res.NextKeyMarker = currentKeyMarker
						res.NextUploadIDMarker = currentUploadIDMarker.String()
						break
					}
				}
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}

			if !foundRow {
				break
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

// uploadChecksum reads the checksum columns of an upload owned by the bucket,
// returning [s3errs.ErrNoSuchUpload] when no such upload exists.
func uploadChecksum(tx *txn, bucketID int64, name string, uploadID s3.UploadID) (checksum objects.MultipartChecksum, _ error) {
	err := tx.QueryRow(`SELECT checksum_algorithm, checksum_type FROM multipart_uploads WHERE upload_id = $1 AND bucket_id = $2 AND name = $3`,
		sqlUploadID(uploadID), bucketID, name).Scan(&checksum.Algorithm, &checksum.Type)
	if errors.Is(err, sql.ErrNoRows) {
		return objects.MultipartChecksum{}, s3errs.ErrNoSuchUpload
	} else if err != nil {
		return objects.MultipartChecksum{}, err
	}
	return checksum, nil
}

func buildUploadsQuery(bucketID int64, prefix, keyMarker string, uploadIDMarker [16]byte, limit int64) (string, []any) {
	where := []string{"bucket_id = ?"}
	args := []any{bucketID}

	// handle prefix
	if prefix != "" {
		where = append(where, "name >= ? AND name < ?")
		args = append(args, prefix, prefix+"\xFF")
	}

	// handle markers
	if keyMarker != "" && uploadIDMarker != [16]byte{} {
		where = append(where, "(name > ? OR (name = ? AND upload_id > ?))")
		args = append(args, keyMarker, keyMarker, sqlUploadID(uploadIDMarker))
	} else if keyMarker != "" {
		where = append(where, "name > ?")
		args = append(args, keyMarker)
	}

	query := fmt.Sprintf("SELECT name, upload_id, created_at FROM multipart_uploads WHERE %s ORDER BY name, upload_id LIMIT ?", strings.Join(where, " AND "))
	args = append(args, limit)
	return query, args
}

// adjustMarkerForCommonPrefix adjusts the key marker if it falls inside a common
// prefix. For example, if prefix="ac", delimiter="/", and marker="acb/x", this
// advances the marker past the "acb/" prefix so it isn't returned twice in
// paginated results.
func adjustMarkerForCommonPrefix(prefix s3.Prefix, keyMarker string) (adjustedKey string, resetUploadID bool) {
	if !prefix.HasDelimiter || keyMarker == "" {
		return keyMarker, false
	}

	markerRemainder := keyMarker
	var prefixLen int
	if after, ok := strings.CutPrefix(keyMarker, prefix.Prefix); ok {
		prefixLen = len(prefix.Prefix)
		markerRemainder = after
	}

	if idx := strings.Index(markerRemainder, prefix.Delimiter); idx != -1 {
		commonPrefix := keyMarker[:prefixLen+idx+len(prefix.Delimiter)]
		return commonPrefix + string([]byte{0xFF}), true
	}

	return keyMarker, false
}
