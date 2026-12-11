package s3

import (
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/SiaFoundation/s3d/s3/s3errs"
)

// Null is used by S3 to represent an explicit empty value in XML responses.
// Such as a VersionID or location.
const Null = "null"

// DefaultRegion is the region S3 reports as an empty LocationConstraint.
const DefaultRegion = "us-east-1"

// Common types
type (
	// UserInfo represents the owner of a resource
	UserInfo struct {
		ID          string `xml:"ID"`
		DisplayName string `xml:"DisplayName"`
	}
)

// Types related to bucket routes
type (
	// BucketInfo represents an S3 bucket
	BucketInfo struct {
		Name         string      `xml:"Name"`
		CreationDate ContentTime `xml:"CreationDate"`
	}

	// ListBucketsResponse is the response to a ListBuckets request
	ListBucketsResponse struct {
		XMLName xml.Name     `xml:"ListAllMyBucketsResult"`
		Xmlns   string       `xml:"xmlns,attr"`
		Owner   *UserInfo    `xml:"Owner,omitempty"`
		Buckets []BucketInfo `xml:"Buckets>Bucket"`
	}

	// PostObjectResponse is the response to a POST Object request whose form
	// asked for a 201.
	PostObjectResponse struct {
		XMLName xml.Name `xml:"PostResponse"`

		Location string `xml:"Location"`
		Bucket   string `xml:"Bucket"`
		Key      string `xml:"Key"`
		ETag     string `xml:"ETag"`
	}
)

// ContentTime is a wrapper around time.Time to provide custom XML marshalling.
type ContentTime struct {
	time.Time
}

// NewContentTime creates a new ContentTime instance.
func NewContentTime(t time.Time) ContentTime {
	return ContentTime{t}
}

// MarshalXML implements custom XML marshalling for ContentTime.
func (c ContentTime) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	// This is the format expected by the aws xml code, not the default.
	if !c.IsZero() {
		var s = c.UTC().Format("2006-01-02T15:04:05.000Z")
		return e.EncodeElement(s, start)
	}
	return nil
}

// HttpTime is a wrapper around time.Time to provide custom XML marshalling.
type HttpTime struct {
	time.Time
}

// NewHttpTime creates a new HttpTime instance.
func NewHttpTime(t time.Time) HttpTime {
	return HttpTime{t}
}

// MarshalXML implements custom XML marshalling for HttpTime.
func (c HttpTime) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	if !c.IsZero() {
		var s = c.UTC().Format(http.TimeFormat)
		return e.EncodeElement(s, start)
	}
	return nil
}

// UnmarshalXML implements custom XML unmarshalling for HttpTime.
func (c *HttpTime) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var value string
	if err := d.DecodeElement(&value, &start); err != nil {
		return err
	}
	t, err := time.Parse(http.TimeFormat, value)
	if err != nil {
		return err
	}
	c.Time = t
	return nil
}

// StdTime returns the standard time.Time value.
func (c *HttpTime) StdTime() time.Time {
	return c.Time
}

// GetBucketLocation is the response to a GetBucketLocation request.
type GetBucketLocation struct {
	XMLName            xml.Name `xml:"LocationConstraint"`
	Xmlns              string   `xml:"xmlns,attr"`
	LocationConstraint string   `xml:",chardata"`
}

type (
	// CommonPrefix is used in Bucket.CommonPrefixes to list partial delimited keys
	// that represent pseudo-directories.
	CommonPrefix struct {
		Prefix string `xml:"Prefix"`
	}

	// Content represents an S3 object in a bucket listing.
	Content struct {
		Key          string       `xml:"Key"`
		LastModified ContentTime  `xml:"LastModified"`
		ETag         string       `xml:"ETag"`
		Size         int64        `xml:"Size"`
		StorageClass StorageClass `xml:"StorageClass"`
		Owner        *UserInfo    `xml:"Owner,omitempty"`
	}

	// ListObjectsV1Result is the response to a ListObjects (v1) request.
	ListObjectsV1Result struct {
		XMLName xml.Name `xml:"ListBucketResult"`
		ListObjectsResultBase

		// Indicates where in the bucket listing begins. Echoed from the
		// request.
		Marker string `xml:"Marker"`

		// When the response is truncated, you can use the key name in this
		// field as the marker in the subsequent request to get the next set
		// of objects.
		NextMarker string `xml:"NextMarker,omitempty"`
	}

	// ListObjectsV2Result is the response to a ListObjectsV2 request.
	ListObjectsV2Result struct {
		XMLName xml.Name `xml:"ListBucketResult"`
		ListObjectsResultBase

		// If ContinuationToken was sent with the request, it is included in the
		// response.
		ContinuationToken *string `xml:"ContinuationToken,omitempty"`

		// Returns the number of keys included in the response. The value is always
		// less than or equal to the MaxKeys value.
		KeyCount int64 `xml:"KeyCount"`

		// If the response is truncated, Amazon S3 returns this parameter with a
		// continuation token. You can specify the token as the continuation-token
		// in your next request to retrieve the next set of keys.
		NextContinuationToken string `xml:"NextContinuationToken,omitempty"`

		// If StartAfter was sent with the request, it is included in the response.
		StartAfter string `xml:"StartAfter,omitempty"`
	}

	// Version represents a version of an S3 object in a ListObjectVersions
	// response.
	Version struct {
		XMLName      xml.Name    `xml:"Version"`
		Key          string      `xml:"Key"`
		VersionID    string      `xml:"VersionId"`
		IsLatest     bool        `xml:"IsLatest"`
		LastModified ContentTime `xml:"LastModified,omitempty"`
		Size         int64       `xml:"Size"`

		// According to the S3 docs, this is always STANDARD for a Version:
		StorageClass StorageClass `xml:"StorageClass"`

		ETag  string    `xml:"ETag"`
		Owner *UserInfo `xml:"Owner,omitempty"`
	}

	// DeleteMarker represents a delete marker in a ListObjectVersions response.
	DeleteMarker struct {
		XMLName      xml.Name    `xml:"DeleteMarker"`
		Key          string      `xml:"Key"`
		VersionID    string      `xml:"VersionId"`
		IsLatest     bool        `xml:"IsLatest"`
		LastModified ContentTime `xml:"LastModified,omitempty"`
		Owner        *UserInfo   `xml:"Owner,omitempty"`
	}

	// VersionListEntry is a Version or DeleteMarker. They share one slice so
	// their interleaved order is preserved; xml emits each under its own XMLName.
	VersionListEntry interface {
		isVersionListEntry()
	}

	// ListObjectVersionsResult is the response to a ListObjectVersions request.
	ListObjectVersionsResult struct {
		XMLName xml.Name `xml:"ListVersionsResult"`
		ListObjectsResultBase

		KeyMarker       string `xml:"KeyMarker"`
		VersionIDMarker string `xml:"VersionIdMarker"`

		// When the number of responses exceeds the value of MaxKeys, NextKeyMarker
		// specifies the first key not returned that satisfies the search criteria.
		// Use this value for the key-marker request parameter in a subsequent
		// request.
		NextKeyMarker string `xml:"NextKeyMarker,omitempty"`

		// When the number of responses exceeds the value of MaxKeys,
		// NextVersionIdMarker specifies the first object version not returned that
		// satisfies the search criteria. Use this value for the version-id-marker
		// request parameter in a subsequent request.
		NextVersionIDMarker string `xml:"NextVersionIdMarker,omitempty"`

		// Versions holds the Version and DeleteMarker elements interleaved in
		// response order: key ascending, then newest version first.
		Versions []VersionListEntry
	}

	// ListObjectsResultBase is the common part of a listing response. The
	// concrete result types declare their own XMLName so they can be marshalled
	// under the correct root element.
	ListObjectsResultBase struct {
		Xmlns string `xml:"xmlns,attr"`

		// Name of the bucket.
		Name string `xml:"Name"`

		// Specifies whether (true) or not (false) all of the results were
		// returned. If the number of results exceeds that specified by MaxKeys,
		// all of the results might not be returned.
		IsTruncated bool `xml:"IsTruncated"`

		// Causes keys that contain the same string between the prefix and the
		// first occurrence of the delimiter to be rolled up into a single result
		// element in the CommonPrefixes collection. These rolled-up keys are not
		// returned elsewhere in the response.
		//
		// NOTE: Each rolled-up result in CommonPrefixes counts as only one return
		// against the MaxKeys value.
		Delimiter string `xml:"Delimiter,omitempty"`

		Prefix string `xml:"Prefix"`

		MaxKeys int64 `xml:"MaxKeys,omitempty"`

		EncodingType string `xml:"EncodingType,omitempty"`

		CommonPrefixes []CommonPrefix `xml:"CommonPrefixes,omitempty"`
		Contents       []*Content     `xml:"Contents"`
	}

	// StorageClass represents the storage class of an S3 object. If not specified,
	// it defaults to "STANDARD".
	StorageClass string
)

func (Version) isVersionListEntry()      {}
func (DeleteMarker) isVersionListEntry() {}

// MarshalXML implements custom XML marshalling for StorageClass to override the
// empty value.
func (s StorageClass) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	if s == "" {
		s = "STANDARD"
	}
	return e.EncodeElement(string(s), start)
}

type (
	// ObjectID represents an object to be deleted in a multi-delete request.
	ObjectID struct {
		Key string `xml:"Key"`

		// ETag, Size and LastModifiedTime are preconditions on the version the
		// delete resolves to, nil when absent. ETag may be the wildcard.
		ETag             *string   `xml:"ETag,omitempty"`
		Size             *int64    `xml:"Size,omitempty"`
		LastModifiedTime *HttpTime `xml:"LastModifiedTime,omitempty"`

		// VersionID addresses a specific version ("" is the null version), or nil
		// when no version was specified.
		// nolint:tagliatelle
		VersionID *string `xml:"VersionId,omitempty"`
	}

	// DeleteRequest represents a multi delete request.
	DeleteRequest struct {
		Objects []ObjectID `xml:"Object"`

		// Quiet is used to enable quiet mode for the request.
		//
		// By default, the operation uses verbose mode in which the response
		// includes the result of deletion of each key in your request. In quiet
		// mode the response includes only keys where the delete operation
		// encountered an error. For a successful deletion, the operation does not
		// return any information about the delete in the response body.
		Quiet bool `xml:"Quiet"`
	}

	// ObjectsDeleteResult contains the response from a multi delete operation.
	ObjectsDeleteResult struct {
		XMLName xml.Name        `xml:"DeleteResult"`
		Deleted []DeletedObject `xml:"Deleted"`
		Error   []ErrorResult   `xml:",omitempty"`
	}

	// DeletedObject describes a single successfully deleted object in a multi
	// delete response.
	DeletedObject struct {
		Key       string `xml:"Key"`
		VersionID string `xml:"VersionId,omitempty"`
		// DeleteMarker is true when the delete created a delete marker or the
		// deleted version was itself a delete marker.
		DeleteMarker bool `xml:"DeleteMarker,omitempty"`
		// DeleteMarkerVersionID is the version ID of the delete marker created
		// or removed by the delete.
		DeleteMarkerVersionID string `xml:"DeleteMarkerVersionId,omitempty"`
	}

	// ErrorResult represents an error encountered while deleting an object
	// during a multi delete operation.
	ErrorResult struct {
		XMLName   xml.Name `xml:"Error"`
		Key       string   `xml:"Key,omitempty"`
		VersionID string   `xml:"VersionId,omitempty"`
		Code      string   `xml:"Code,omitempty"`
		Message   string   `xml:"Message,omitempty"`
		Resource  string   `xml:"Resource,omitempty"`
		RequestID string   `xml:"RequestId,omitempty"`
	}
)

type (
	// ObjectCopyResult contains the response from a CopyObject operation.
	ObjectCopyResult struct {
		XMLName      xml.Name    `xml:"CopyObjectResult"`
		ETag         string      `xml:"ETag"`
		LastModified ContentTime `xml:"LastModified,omitempty"`
	}

	// PartCopyResult contains the response from an UploadPartCopy operation.
	PartCopyResult struct {
		XMLName      xml.Name    `xml:"CopyPartResult"`
		ETag         string      `xml:"ETag"`
		LastModified ContentTime `xml:"LastModified,omitempty"`
		ChecksumElements
	}
)

type (
	// InitiateMultipartUploadResponse matches the XML response returned by AWS
	// when creating a multipart upload.
	InitiateMultipartUploadResponse struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		Xmlns    string   `xml:"xmlns,attr"`
		Bucket   string   `xml:"Bucket"`
		Key      string   `xml:"Key"`
		UploadID string   `xml:"UploadId"`
	}

	// ListPartsResponse matches the XML response returned by AWS when listing
	// uploaded parts for an in-progress multipart upload.
	ListPartsResponse struct {
		XMLName              xml.Name             `xml:"ListPartsResult"`
		Xmlns                string               `xml:"xmlns,attr"`
		Bucket               string               `xml:"Bucket"`
		Key                  string               `xml:"Key"`
		UploadID             string               `xml:"UploadId"`
		PartNumberMarker     int                  `xml:"PartNumberMarker"`
		NextPartNumberMarker int                  `xml:"NextPartNumberMarker,omitempty"`
		MaxParts             int64                `xml:"MaxParts"`
		IsTruncated          bool                 `xml:"IsTruncated"`
		StorageClass         StorageClass         `xml:"StorageClass"`
		ChecksumAlgorithm    ChecksumAlgorithm    `xml:"ChecksumAlgorithm,omitempty"`
		ChecksumType         ChecksumType         `xml:"ChecksumType,omitempty"`
		Initiator            *UserInfo            `xml:"Initiator,omitempty"`
		Owner                *UserInfo            `xml:"Owner,omitempty"`
		Parts                []ListedPartResponse `xml:"Part"`
	}

	// ListedPartResponse represents a single part entry in a ListParts response.
	ListedPartResponse struct {
		PartNumber   int         `xml:"PartNumber"`
		LastModified ContentTime `xml:"LastModified,omitempty"`
		ETag         string      `xml:"ETag"`
		Size         int64       `xml:"Size"`
		ChecksumElements
	}

	// CompleteMultipartUploadRequest matches the XML request body sent when
	// completing a multipart upload.
	CompleteMultipartUploadRequest struct {
		XMLName xml.Name                `xml:"CompleteMultipartUpload"`
		Parts   []CompleteMultipartPart `xml:"Part"`
	}

	// CompleteMultipartPart represents a single part in a
	// CompleteMultipartUploadRequest.
	CompleteMultipartPart struct {
		PartNumber int    `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
		ChecksumElements
	}

	// CompleteMultipartUploadResponse matches the XML response returned after a
	// successful CompleteMultipartUpload operation.
	CompleteMultipartUploadResponse struct {
		XMLName      xml.Name     `xml:"CompleteMultipartUploadResult"`
		Xmlns        string       `xml:"xmlns,attr"`
		Location     string       `xml:"Location"`
		Bucket       string       `xml:"Bucket"`
		Key          string       `xml:"Key"`
		ETag         string       `xml:"ETag"`
		ChecksumType ChecksumType `xml:"ChecksumType,omitempty"`
		ChecksumElements
	}

	// ListMultipartUploadsResponse is the response to a ListMultipartUploads
	// request.
	ListMultipartUploadsResponse struct {
		XMLName            xml.Name                `xml:"ListMultipartUploadsResult"`
		Xmlns              string                  `xml:"xmlns,attr"`
		Bucket             string                  `xml:"Bucket"`
		KeyMarker          string                  `xml:"KeyMarker,omitempty"`
		UploadIDMarker     string                  `xml:"UploadIdMarker,omitempty"`
		NextKeyMarker      string                  `xml:"NextKeyMarker,omitempty"`
		NextUploadIDMarker string                  `xml:"NextUploadIdMarker,omitempty"`
		MaxUploads         int64                   `xml:"MaxUploads"`
		IsTruncated        bool                    `xml:"IsTruncated"`
		Prefix             string                  `xml:"Prefix,omitempty"`
		Delimiter          string                  `xml:"Delimiter,omitempty"`
		CommonPrefixes     []CommonPrefix          `xml:"CommonPrefixes,omitempty"`
		Uploads            []ListedMultipartUpload `xml:"Upload"`
	}

	// ListedMultipartUpload represents a single multipart upload in a listing.
	ListedMultipartUpload struct {
		Key          string       `xml:"Key"`
		UploadID     string       `xml:"UploadId"`
		Initiator    *UserInfo    `xml:"Initiator,omitempty"`
		Owner        *UserInfo    `xml:"Owner,omitempty"`
		StorageClass StorageClass `xml:"StorageClass"`
		Initiated    ContentTime  `xml:"Initiated"`
	}
)

// Types related to bucket lifecycle routes
type (
	// LifecycleConfiguration is the S3 bucket lifecycle configuration document.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketLifecycleConfiguration.html
	LifecycleConfiguration struct {
		XMLName xml.Name `xml:"LifecycleConfiguration" json:"-"`
		// Xmlns is omitempty, unlike other messages, because the configuration
		// is also marshaled for persistence, where the namespace attribute is
		// left out.
		Xmlns string          `xml:"xmlns,attr,omitempty" json:"-"`
		Rules []LifecycleRule `xml:"Rule" json:"rules"`
	}

	// LifecycleRule is a single lifecycle rule.
	LifecycleRule struct {
		ID     string `xml:"ID,omitempty" json:"id,omitempty"`
		Status string `xml:"Status" json:"status"`
		// Prefix is the deprecated rule-level prefix. Newer clients use Filter
		// instead. At most one of Prefix and Filter may be set.
		Prefix                         *string                         `xml:"Prefix,omitempty" json:"prefix,omitempty"`
		Filter                         *LifecycleFilter                `xml:"Filter,omitempty" json:"filter,omitempty"`
		Expiration                     *LifecycleExpiration            `xml:"Expiration,omitempty" json:"expiration,omitempty"`
		AbortIncompleteMultipartUpload *AbortIncompleteMultipartUpload `xml:"AbortIncompleteMultipartUpload,omitempty" json:"abortIncompleteMultipartUpload,omitempty"`
		// The remaining actions are parsed only so they can be rejected during
		// validation; dropping an action a client asked for would misrepresent
		// the stored configuration.
		Transitions                  []LifecycleUnsupportedAction `xml:"Transition,omitempty" json:"transitions,omitempty"`
		NoncurrentVersionTransitions []LifecycleUnsupportedAction `xml:"NoncurrentVersionTransition,omitempty" json:"noncurrentVersionTransitions,omitempty"`

		NoncurrentVersionExpiration *LifecycleNoncurrentVersionExpiration `xml:"NoncurrentVersionExpiration,omitempty" json:"noncurrentVersionExpiration,omitempty"`
	}

	// LifecycleUnsupportedAction marks the presence of a lifecycle action this
	// server does not support. Its contents are not modeled; presence alone
	// causes validation to fail.
	LifecycleUnsupportedAction struct{}

	// LifecycleFilter restricts the objects a rule applies to.
	LifecycleFilter struct {
		Prefix                *string               `xml:"Prefix,omitempty" json:"prefix,omitempty"`
		Tag                   *Tag                  `xml:"Tag,omitempty" json:"tag,omitempty"`
		And                   *LifecycleAndOperator `xml:"And,omitempty" json:"and,omitempty"`
		ObjectSizeGreaterThan *int64                `xml:"ObjectSizeGreaterThan,omitempty" json:"objectSizeGreaterThan,omitempty"`
		ObjectSizeLessThan    *int64                `xml:"ObjectSizeLessThan,omitempty" json:"objectSizeLessThan,omitempty"`
	}

	// LifecycleAndOperator combines multiple filter predicates.
	LifecycleAndOperator struct {
		Prefix                *string `xml:"Prefix,omitempty" json:"prefix,omitempty"`
		Tags                  TagSet  `xml:"Tag" json:"tags,omitempty"`
		ObjectSizeGreaterThan *int64  `xml:"ObjectSizeGreaterThan,omitempty" json:"objectSizeGreaterThan,omitempty"`
		ObjectSizeLessThan    *int64  `xml:"ObjectSizeLessThan,omitempty" json:"objectSizeLessThan,omitempty"`
	}

	// LifecycleNoncurrentVersionExpiration describes when noncurrent object
	// versions expire.
	LifecycleNoncurrentVersionExpiration struct {
		NoncurrentDays          int  `xml:"NoncurrentDays,omitempty" json:"noncurrentDays,omitempty"`
		NewerNoncurrentVersions *int `xml:"NewerNoncurrentVersions,omitempty" json:"newerNoncurrentVersions,omitempty"`
	}

	// LifecycleExpiration describes when current object versions expire.
	LifecycleExpiration struct {
		Days                      int    `xml:"Days,omitempty" json:"days,omitempty"`
		Date                      string `xml:"Date,omitempty" json:"date,omitempty"`
		ExpiredObjectDeleteMarker *bool  `xml:"ExpiredObjectDeleteMarker,omitempty" json:"expiredObjectDeleteMarker,omitempty"`
	}

	// AbortIncompleteMultipartUpload describes when incomplete multipart
	// uploads are aborted.
	AbortIncompleteMultipartUpload struct {
		DaysAfterInitiation int `xml:"DaysAfterInitiation" json:"daysAfterInitiation"`
	}
)

// Types related to bucket versioning routes
type (
	// PolicyStatus is the response to GetBucketPolicyStatus.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketPolicyStatus.html
	PolicyStatus struct {
		XMLName xml.Name `xml:"PolicyStatus"`
		Xmlns   string   `xml:"xmlns,attr,omitempty"`
		// IsPublic is true when the policy grants access to callers not
		// limited to fixed principals or conditions, as S3 classifies it.
		IsPublic bool `xml:"IsPublic"`
	}

	// VersioningConfiguration is the S3 bucket versioning configuration
	// document used by PutBucketVersioning and GetBucketVersioning.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketVersioning.html
	VersioningConfiguration struct {
		XMLName xml.Name `xml:"VersioningConfiguration"`
		Xmlns   string   `xml:"xmlns,attr,omitempty"`
		// Status is the versioning state of the bucket: "Enabled" or
		// "Suspended". It is omitted when the bucket has never been configured.
		Status string `xml:"Status,omitempty"`
		// MfaDelete reflects the MFA delete state. MFA delete is not supported,
		// so this is only parsed to reject attempts to enable it.
		MfaDelete string `xml:"MfaDelete,omitempty"`
	}
)

// Types related to object lock routes
type (
	// ObjectLockConfiguration is the S3 bucket object lock configuration
	// document used by PutObjectLockConfiguration and
	// GetObjectLockConfiguration.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectLockConfiguration.html
	ObjectLockConfiguration struct {
		XMLName xml.Name `xml:"ObjectLockConfiguration" json:"-"`
		Xmlns   string   `xml:"xmlns,attr,omitempty" json:"-"`
		// ObjectLockEnabled is "Enabled", the only value AWS defines.
		ObjectLockEnabled string `xml:"ObjectLockEnabled,omitempty" json:"objectLockEnabled,omitempty"`
		// Rule holds the default retention and is absent when the bucket has
		// none.
		Rule *ObjectLockRule `xml:"Rule,omitempty" json:"rule,omitempty"`
	}

	// ObjectLockRule wraps a bucket's default retention.
	ObjectLockRule struct {
		DefaultRetention *DefaultRetention `xml:"DefaultRetention,omitempty" json:"defaultRetention,omitempty"`
	}

	// DefaultRetention is the retention stamped on every new version written
	// to the bucket unless the request carries its own.
	DefaultRetention struct {
		// Mode is "GOVERNANCE" or "COMPLIANCE".
		Mode string `xml:"Mode,omitempty" json:"mode,omitempty"`
		// Exactly one of Days and Years is set.
		Days  *int `xml:"Days,omitempty" json:"days,omitempty"`
		Years *int `xml:"Years,omitempty" json:"years,omitempty"`
		// DefaultEventHold is not supported and is only parsed to reject it.
		DefaultEventHold *EventHoldDuration `xml:"DefaultEventHold,omitempty" json:"defaultEventHold,omitempty"`
	}

	// EventHoldDuration is an event hold duration in days or years.
	EventHoldDuration struct {
		Days  *int `xml:"Days,omitempty" json:"days,omitempty"`
		Years *int `xml:"Years,omitempty" json:"years,omitempty"`
	}

	// ObjectRetention is the retention on a single object version, used by
	// PutObjectRetention and GetObjectRetention.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectRetention.html
	ObjectRetention struct {
		XMLName xml.Name `xml:"Retention"`
		Xmlns   string   `xml:"xmlns,attr,omitempty"`
		// Mode and RetainUntilDate are both absent when the request clears
		// the retention.
		Mode            string `xml:"Mode,omitempty"`
		RetainUntilDate string `xml:"RetainUntilDate,omitempty"`

		EventHold         *string            `xml:"EventHold,omitempty"`
		EventHoldDuration *EventHoldDuration `xml:"EventHoldDuration,omitempty"`
	}

	// ObjectLegalHold is the legal hold on a single object version, used by
	// PutObjectLegalHold and GetObjectLegalHold.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectLegalHold.html
	ObjectLegalHold struct {
		XMLName xml.Name `xml:"LegalHold"`
		Xmlns   string   `xml:"xmlns,attr,omitempty"`
		// Status is "ON" or "OFF".
		Status string `xml:"Status,omitempty"`
	}

	// Tag is a case-sensitive S3 tag key and value.
	Tag struct {
		Key   string `xml:"Key" json:"key"`
		Value string `xml:"Value" json:"value"`
	}

	// TagSet is the complete set of tags attached to a bucket or object
	// version.
	TagSet []Tag

	// Tagging is the tag set of a bucket or object version, used by the
	// bucket and object tagging APIs.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectTagging.html
	Tagging struct {
		XMLName xml.Name `xml:"Tagging"`
		Xmlns   string   `xml:"xmlns,attr,omitempty"`
		TagSet  TagSet   `xml:"TagSet>Tag"`
	}
)

// Types related to object attributes routes
type (
	// GetObjectAttributesResponse is the response to a GetObjectAttributes
	// request. Every element the request did not ask for is left out.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectAttributes.html
	GetObjectAttributesResponse struct {
		XMLName      xml.Name             `xml:"GetObjectAttributesResponse"`
		Xmlns        string               `xml:"xmlns,attr"`
		ETag         string               `xml:"ETag,omitempty"`
		Checksum     *ChecksumResponse    `xml:"Checksum,omitempty"`
		ObjectParts  *ObjectPartsResponse `xml:"ObjectParts,omitempty"`
		StorageClass StorageClass         `xml:"StorageClass,omitempty"`
		ObjectSize   *int64               `xml:"ObjectSize,omitempty"`
	}

	// ChecksumResponse is the additional checksum stored with an object and how
	// it covers the object.
	ChecksumResponse struct {
		ChecksumElements
		ChecksumType ChecksumType `xml:"ChecksumType,omitempty"`
	}

	// ObjectPartsResponse is the page of parts a multipart object reports.
	// PartsCount is the object's total, independent of the page.
	ObjectPartsResponse struct {
		IsTruncated          bool                 `xml:"IsTruncated"`
		MaxParts             int                  `xml:"MaxParts"`
		NextPartNumberMarker int                  `xml:"NextPartNumberMarker,omitempty"`
		PartNumberMarker     int                  `xml:"PartNumberMarker"`
		Parts                []ObjectPartResponse `xml:"Part"`
		PartsCount           int32                `xml:"PartsCount"`
	}

	// ObjectPartResponse represents a single part entry in a
	// GetObjectAttributes response.
	ObjectPartResponse struct {
		ChecksumElements
		PartNumber int   `xml:"PartNumber"`
		Size       int64 `xml:"Size"`
	}
)

// ChecksumElements are the per algorithm checksum elements a multipart message
// carries. At most one is set.
type ChecksumElements struct {
	ChecksumCRC32     string `xml:"ChecksumCRC32,omitempty"`
	ChecksumCRC32C    string `xml:"ChecksumCRC32C,omitempty"`
	ChecksumCRC64NVME string `xml:"ChecksumCRC64NVME,omitempty"`
	ChecksumSHA1      string `xml:"ChecksumSHA1,omitempty"`
	ChecksumSHA256    string `xml:"ChecksumSHA256,omitempty"`
}

// NewChecksumElements returns the elements for an algorithm with value in the
// matching slot. An algorithm with no element leaves all of them unset.
func NewChecksumElements(a ChecksumAlgorithm, value string) ChecksumElements {
	var elements ChecksumElements
	if field := elements.field(a); field != nil {
		*field = value
	}
	return elements
}

// field returns the element for an algorithm, nil when it has none.
func (e *ChecksumElements) field(a ChecksumAlgorithm) *string {
	switch a {
	case ChecksumCRC32:
		return &e.ChecksumCRC32
	case ChecksumCRC32C:
		return &e.ChecksumCRC32C
	case ChecksumCRC64NVME:
		return &e.ChecksumCRC64NVME
	case ChecksumSHA1:
		return &e.ChecksumSHA1
	case ChecksumSHA256:
		return &e.ChecksumSHA256
	}
	return nil
}

// Value returns the one element that is set and the algorithm it belongs to,
// both empty when none is set. More than one set element wraps
// [s3errs.ErrInvalidRequest], and a value that is not base64 of the algorithm's
// digest size wraps [s3errs.ErrBadDigest]. A composite value carrying a part
// count suffix such as "-3" is validated on the digest before the suffix. The
// value is returned as it arrived so a caller can compare a composite verbatim.
func (e ChecksumElements) Value() (ChecksumAlgorithm, string, error) {
	var algorithm ChecksumAlgorithm
	var value string
	var count int
	for candidate := range checksumTypes {
		if v := *e.field(candidate); v != "" {
			algorithm, value = candidate, v
			count++
		}
	}
	if count > 1 {
		return "", "", fmt.Errorf("found %d checksums, expected at most one: %w", count, s3errs.ErrInvalidRequest)
	} else if count == 0 {
		return "", "", nil
	}

	digest := value
	if base, parts, ok := strings.Cut(value, "-"); ok && parts != "" && strings.Trim(parts, "0123456789") == "" {
		digest = base
	}

	sum, err := base64.StdEncoding.DecodeString(digest)
	if err != nil || len(sum) != algorithm.NewHash().Size() {
		return "", "", fmt.Errorf("checksum %q is not a %s digest: %w", value, algorithm, s3errs.ErrBadDigest)
	}
	return algorithm, value, nil
}
