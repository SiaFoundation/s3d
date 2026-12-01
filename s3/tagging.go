package s3

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/SiaFoundation/s3d/s3/s3errs"
	"go.uber.org/zap"
)

// the tagging headers a write or a GET Object may carry
const (
	HeaderTagging          = "X-Amz-Tagging"
	HeaderTaggingDirective = "X-Amz-Tagging-Directive"
	HeaderTaggingCount     = "X-Amz-Tagging-Count"
)

// the values of [HeaderTaggingDirective]
const (
	TaggingDirectiveCopy    = "COPY"
	TaggingDirectiveReplace = "REPLACE"
)

// ObjectTagging is the tag set of an object version, as returned by
// [Backend.GetObjectTagging].
type ObjectTagging struct {
	Tags TagSet
	// Version addresses the version explicitly, so a later call acts on the
	// same one.
	Version VersionRequest
	// VersionID is the wire-encoded version to report, or "" for the current
	// version of an unversioned bucket.
	VersionID string
}

// ObjectTaggingResult contains information about the result of a
// PutObjectTagging or DeleteObjectTagging operation.
type ObjectTaggingResult struct {
	// VersionID is the wire-encoded version to report, or "" for the current
	// version of an unversioned bucket.
	VersionID string
}

// tagLimits are S3's limits on a tag set.
type tagLimits struct {
	count      int
	countUTF16 bool // count lengths in UTF-16 code units, not characters

	// tooMany is returned for a set over count
	tooMany s3errs.Error
}

var (
	objectTagLimits = tagLimits{count: 10, countUTF16: true, tooMany: s3errs.ErrBadRequestObjectTagCount}
	bucketTagLimits = tagLimits{count: 50, tooMany: s3errs.ErrBadRequestBucketTagCount}
)

// the maximum lengths of a tag key and value
const (
	maxTagKeyLength   = 128
	maxTagValueLength = 256
)

// validate checks S3's tag limits, character set, reserved prefix and unique
// keys. Keys differing only in case are rejected too: policy condition keys are
// case insensitive, so such keys would share one and could not be evaluated
// safely.
func (tags TagSet) validate(limits tagLimits) error {
	if len(tags) > limits.count {
		return limits.tooMany
	}
	seen := make(map[string]bool)
	for _, tag := range tags {
		lower := strings.ToLower(tag.Key)
		if seen[lower] {
			return fmt.Errorf("duplicate tag key %q: %w", tag.Key, s3errs.ErrInvalidTag)
		}
		seen[lower] = true
		if tag.Key == "" {
			return fmt.Errorf("a tag key must not be empty: %w", s3errs.ErrInvalidTag)
		} else if strings.HasPrefix(strings.ToLower(tag.Key), "aws:") {
			return fmt.Errorf("tag key %q uses the reserved aws: prefix: %w", tag.Key, s3errs.ErrInvalidTag)
		} else if err := validateTagString(tag.Key, maxTagKeyLength, limits); err != nil {
			return fmt.Errorf("tag key %q: %w", tag.Key, err)
		} else if err := validateTagString(tag.Value, maxTagValueLength, limits); err != nil {
			return fmt.Errorf("tag value %q: %w", tag.Value, err)
		}
	}
	return nil
}

// validateTagString checks the length and character set of a tag key or value.
func validateTagString(s string, maxLength int, limits tagLimits) error {
	if !utf8.ValidString(s) {
		return fmt.Errorf("invalid UTF-8: %w", s3errs.ErrInvalidTag)
	}
	length := utf8.RuneCountInString(s)
	if limits.countUTF16 {
		length = len(utf16.Encode([]rune(s)))
	}
	if length > maxLength {
		return fmt.Errorf("longer than %d characters: %w", maxLength, s3errs.ErrInvalidTag)
	}
	// S3 allows [\p{L}\p{Z}\p{N}_.:/=+\-@]; tabs and newlines are not \p{Z}
	for _, r := range s {
		if !unicode.IsLetter(r) && !unicode.IsNumber(r) && !unicode.Is(unicode.Z, r) && !strings.ContainsRune("_.:/=+@-", r) {
			return fmt.Errorf("invalid character %q: %w", r, s3errs.ErrInvalidTag)
		}
	}
	return nil
}

// Matches reports whether all tags in the filter occur in tags.
func (filter TagSet) Matches(tags TagSet) bool {
	for _, required := range filter {
		if !slices.Contains(tags, required) {
			return false
		}
	}
	return true
}

// tagXMLNode decodes a Tagging document strictly. A tag set replaces the
// existing one, so decoding a document missing its TagSet leniently would clear
// the tags rather than fail with MalformedXML as S3 does.
type tagXMLNode struct {
	Attributes []xml.Attr `xml:",any,attr"`
	XMLName    xml.Name
	Text       string       `xml:",chardata"`
	Children   []tagXMLNode `xml:",any"`
}

// parseTaggingXML parses a Tagging document strictly and validates its tags
// against limits.
func parseTaggingXML(body []byte, limits tagLimits) (TagSet, error) {
	d := xml.NewDecoder(bytes.NewReader(body))
	start, err := nextXMLElement(d)
	if err != nil {
		return nil, s3errs.ErrMalformedXML
	}
	var root tagXMLNode
	if err := d.DecodeElement(&root, &start); err != nil {
		return nil, s3errs.ErrMalformedXML
	} else if _, err := nextXMLElement(d); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("content after the Tagging element: %w", s3errs.ErrMalformedXML)
	}

	if !validTagXMLNode(root, root.XMLName.Space) {
		return nil, fmt.Errorf("unexpected namespace or attribute: %w", s3errs.ErrMalformedXML)
	} else if root.XMLName.Local != "Tagging" || len(root.Children) != 1 || root.Children[0].XMLName.Local != "TagSet" || strings.TrimSpace(root.Text) != "" {
		return nil, fmt.Errorf("a Tagging element must contain exactly one TagSet: %w", s3errs.ErrMalformedXML)
	}
	set := root.Children[0]
	if strings.TrimSpace(set.Text) != "" {
		return nil, fmt.Errorf("unexpected text in TagSet: %w", s3errs.ErrMalformedXML)
	}

	tags := make(TagSet, 0, len(set.Children))
	for _, node := range set.Children {
		if node.XMLName.Local != "Tag" || len(node.Children) != 2 || strings.TrimSpace(node.Text) != "" {
			return nil, fmt.Errorf("a Tag must contain exactly one Key and one Value: %w", s3errs.ErrMalformedXML)
		}
		var tag Tag
		seen := make(map[string]bool)
		for _, child := range node.Children {
			if len(child.Children) != 0 || seen[child.XMLName.Local] {
				return nil, fmt.Errorf("a Tag must contain exactly one Key and one Value: %w", s3errs.ErrMalformedXML)
			}
			seen[child.XMLName.Local] = true
			switch child.XMLName.Local {
			case "Key":
				tag.Key = child.Text
			case "Value":
				tag.Value = child.Text
			default:
				return nil, fmt.Errorf("unknown Tag element %q: %w", child.XMLName.Local, s3errs.ErrMalformedXML)
			}
		}
		tags = append(tags, tag)
	}
	if err := tags.validate(limits); err != nil {
		return nil, err
	}
	return tags, nil
}

// nextXMLElement returns the next start element, allowing only whitespace,
// comments and processing instructions before it, or io.EOF at the end of the
// document. [xml.Decoder.Decode] would skip any text before it.
func nextXMLElement(d *xml.Decoder) (xml.StartElement, error) {
	for {
		token, err := d.Token()
		if err != nil {
			return xml.StartElement{}, err
		}
		switch token := token.(type) {
		case xml.StartElement:
			return token, nil
		case xml.CharData:
			if strings.TrimSpace(string(token)) != "" {
				return xml.StartElement{}, s3errs.ErrMalformedXML
			}
		case xml.Comment, xml.ProcInst:
		default:
			return xml.StartElement{}, s3errs.ErrMalformedXML
		}
	}
}

// validTagXMLNode reports whether node and its children are in namespace,
// which is empty or the S3 namespace, and carry no attributes other than
// namespace declarations.
func validTagXMLNode(node tagXMLNode, namespace string) bool {
	if namespace != "" && namespace != "http://s3.amazonaws.com/doc/2006-03-01/" || node.XMLName.Space != namespace {
		return false
	}
	for _, attr := range node.Attributes {
		if attr.Name.Local != "xmlns" && attr.Name.Space != "xmlns" {
			return false
		}
	}
	for _, child := range node.Children {
		if !validTagXMLNode(child, namespace) {
			return false
		}
	}
	return true
}

// requestTags parses the X-Amz-Tagging header, keeping the client's order,
// which [url.ParseQuery] would not.
func requestTags(h http.Header) (TagSet, error) {
	var tags TagSet
	for pair := range strings.SplitSeq(h.Get(HeaderTagging), "&") {
		if pair == "" {
			continue
		} else if strings.Contains(pair, ";") {
			return nil, fmt.Errorf("%s must not contain ';': %w", HeaderTagging, s3errs.ErrInvalidTag)
		}
		key, value, _ := strings.Cut(pair, "=")
		key, keyErr := url.QueryUnescape(key)
		value, valueErr := url.QueryUnescape(value)
		if err := errors.Join(keyErr, valueErr); err != nil {
			return nil, fmt.Errorf("invalid %s: %v: %w", HeaderTagging, err, s3errs.ErrInvalidTag)
		}
		tags = append(tags, Tag{Key: key, Value: value})
	}
	if err := tags.validate(objectTagLimits); err != nil {
		return nil, err
	}
	return tags, nil
}

// readTagging reads a tag set from a request body. S3 requires a bucket's tag
// set to carry Content-MD5 or a checksum, while an object's may omit both.
func readTagging(r *http.Request, limits tagLimits, digestRequired bool) (TagSet, error) {
	body, err := readDigestedBody(r, digestRequired)
	if err != nil {
		return nil, err
	}
	return parseTaggingXML(body, limits)
}

// routeBucketTagging routes the ?tagging bucket subresource.
func (s *s3) routeBucketTagging(r *http.Request) (operation, error) {
	switch r.Method {
	case http.MethodPut:
		return operation{action: actionPutBucketTagging, serve: s.putBucketTagging}, nil
	case http.MethodGet:
		return operation{action: actionGetBucketTagging, serve: s.getBucketTagging}, nil
	case http.MethodDelete:
		// S3 has no separate delete action
		return operation{action: actionPutBucketTagging, serve: s.deleteBucketTagging}, nil
	default:
		return operation{}, s3errs.ErrMethodNotAllowed
	}
}

// putBucketTagging handles PUT Bucket tagging requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketTagging.html
func (s *s3) putBucketTagging(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	s.logger.Debug("putting bucket tagging", zap.String("bucket", access.bucket))

	tags, err := readTagging(r, bucketTagLimits, true)
	if err != nil {
		return err
	} else if err := s.backend.PutBucketTagging(r.Context(), access.bucketID, tags); err != nil {
		return err
	}
	// S3 answers with 204, though its reference documents 200
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// getBucketTagging handles GET Bucket tagging requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketTagging.html
func (s *s3) getBucketTagging(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	s.logger.Debug("getting bucket tagging", zap.String("bucket", access.bucket))

	tags, err := s.backend.GetBucketTagging(r.Context(), access.bucketID)
	if err != nil {
		return err
	}
	return writeXMLResponse(w, http.StatusOK, Tagging{
		Xmlns:  "http://s3.amazonaws.com/doc/2006-03-01/",
		TagSet: tags,
	})
}

// deleteBucketTagging handles DELETE Bucket tagging requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucketTagging.html
func (s *s3) deleteBucketTagging(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	s.logger.Debug("deleting bucket tagging", zap.String("bucket", access.bucket))

	if err := s.backend.DeleteBucketTagging(r.Context(), access.bucketID); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// routeObjectTagging routes the ?tagging object subresource. Each action is
// checked by its handler, against the existing tags of the addressed version
// when a statement naming the action reads them.
func (s *s3) routeObjectTagging(r *http.Request, object string, version VersionRequest) (operation, error) {
	var action string
	var handler func(http.ResponseWriter, *http.Request, *bucketAccess, string, string, VersionRequest) error
	switch r.Method {
	case http.MethodPut:
		action, handler = versionedAction(version, actionPutObjectTagging, actionPutObjectVersionTagging), s.putObjectTagging
	case http.MethodGet:
		action, handler = versionedAction(version, actionGetObjectTagging, actionGetObjectVersionTagging), s.getObjectTagging
	case http.MethodDelete:
		action, handler = versionedAction(version, actionDeleteObjectTagging, actionDeleteObjectVersionTagging), s.deleteObjectTagging
	default:
		return operation{}, s3errs.ErrMethodNotAllowed
	}
	return operation{action: action, existingTagConditions: true, serve: func(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
		return handler(w, r, access, action, object, version)
	}}, nil
}

// putObjectTagging handles PUT Object tagging requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectTagging.html
func (s *s3) putObjectTagging(w http.ResponseWriter, r *http.Request, access *bucketAccess, action, object string, version VersionRequest) error {
	s.logger.Debug("putting object tagging", zap.String("bucket", access.bucket), zap.String("object", object))

	// an invalid body is reported only once the action is allowed
	tags, bodyErr := readTagging(r, objectTagLimits, false)
	target, err := s.authorizeTaggingUpdate(r, access, action, object, version, requestTagPolicyContext(tags))
	if err != nil {
		return err
	} else if bodyErr != nil {
		return bodyErr
	}
	result, err := s.backend.PutObjectTagging(r.Context(), access.bucketID, object, target, tags)
	if err != nil {
		// the authorized version may have been deleted since
		return access.hideMissing(err, object)
	}
	if result.VersionID != "" {
		w.Header().Set("x-amz-version-id", result.VersionID)
	}
	return nil
}

// getObjectTagging handles GET Object tagging requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectTagging.html
func (s *s3) getObjectTagging(w http.ResponseWriter, r *http.Request, access *bucketAccess, action, object string, version VersionRequest) error {
	s.logger.Debug("getting object tagging", zap.String("bucket", access.bucket), zap.String("object", object))

	tagging, err := s.authorizeObjectTagging(r, access, action, object, version, nil)
	if err != nil {
		return err
	}
	if tagging.VersionID != "" {
		w.Header().Set("x-amz-version-id", tagging.VersionID)
	}
	return writeXMLResponse(w, http.StatusOK, Tagging{
		Xmlns:  "http://s3.amazonaws.com/doc/2006-03-01/",
		TagSet: tagging.Tags,
	})
}

// deleteObjectTagging handles DELETE Object tagging requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjectTagging.html
func (s *s3) deleteObjectTagging(w http.ResponseWriter, r *http.Request, access *bucketAccess, action, object string, version VersionRequest) error {
	s.logger.Debug("deleting object tagging", zap.String("bucket", access.bucket), zap.String("object", object))

	target, err := s.authorizeTaggingUpdate(r, access, action, object, version, nil)
	if err != nil {
		return err
	}
	result, err := s.backend.DeleteObjectTagging(r.Context(), access.bucketID, object, target)
	if err != nil {
		// the authorized version may have been deleted since
		return access.hideMissing(err, object)
	}
	if result.VersionID != "" {
		w.Header().Set("x-amz-version-id", result.VersionID)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// authorizeObjectTagging looks up the addressed version of object and checks
// that the caller may perform action on it, given the extra context keys and,
// when a statement naming action reads them, its existing tags.
func (s *s3) authorizeObjectTagging(r *http.Request, access *bucketAccess, action, object string, version VersionRequest, extra policyContext) (ObjectTagging, error) {
	tagging, err := s.authorizeVersion(r, access, action, object, version, extra)
	if isMissingOrDeleteMarker(err) {
		return ObjectTagging{}, access.hideMissing(err, object)
	}
	return tagging, err
}

// authorizeTaggingUpdate checks that the caller may perform action, which
// replaces or removes the tags of the addressed version of object, and returns
// the version the update must address. Only when a statement naming action
// reads the existing tags does it look the version up, and then it returns the
// version addressed explicitly.
func (s *s3) authorizeTaggingUpdate(r *http.Request, access *bucketAccess, action, object string, version VersionRequest, extra policyContext) (VersionRequest, error) {
	if !access.usesExistingTags(action) {
		return version, access.assertVersionAllowed(action, object, version, nil, extra)
	}
	tagging, err := s.authorizeObjectTagging(r, access, action, object, version, extra)
	return tagging.Version, err
}

// authorizeVersion is [s3.authorizeObjectTagging] without hiding a missing
// version, which it reports only once the caller is allowed the action. When
// no statement naming action reads the existing tags, the caller is checked
// before the lookup.
func (s *s3) authorizeVersion(r *http.Request, access *bucketAccess, action, object string, version VersionRequest, extra policyContext) (ObjectTagging, error) {
	if !access.usesExistingTags(action) {
		if err := access.assertVersionAllowed(action, object, version, nil, extra); err != nil {
			return ObjectTagging{}, err
		}
		return s.backend.GetObjectTagging(r.Context(), access.bucketID, object, version)
	}
	tagging, err := s.backend.GetObjectTagging(r.Context(), access.bucketID, object, version)
	if err != nil && !isMissingOrDeleteMarker(err) {
		return ObjectTagging{}, err
	}
	if denied := access.assertVersionAllowed(action, object, version, tagging.Tags, extra); denied != nil {
		return ObjectTagging{}, denied
	} else if err != nil {
		return ObjectTagging{}, err
	}
	return tagging, nil
}

// isMissingOrDeleteMarker reports whether err is a backend's report that the
// addressed version does not exist or is a delete marker, which has no tags.
func isMissingOrDeleteMarker(err error) bool {
	return errors.Is(err, s3errs.ErrNoSuchKey) || errors.Is(err, s3errs.ErrNoSuchVersion) || errors.Is(err, s3errs.ErrMethodNotAllowed)
}

// existingTagActions are the implemented actions S3 supplies a version's
// existing tags to.
//
// https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazons3.html
var existingTagActions = map[string]struct{}{
	actionGetIncompleteUpload:        {},
	actionGetObject:                  {},
	actionGetObjectVersion:           {},
	actionGetObjectAttributes:        {},
	actionGetObjectVersionAttributes: {},
	actionGetObjectTagging:           {},
	actionGetObjectVersionTagging:    {},
	actionPutObjectTagging:           {},
	actionPutObjectVersionTagging:    {},
	actionDeleteObjectTagging:        {},
	actionDeleteObjectVersionTagging: {},
}

// usesExistingTags reports whether S3 supplies existing object tags to action
// and a statement naming action reads them.
func (a *bucketAccess) usesExistingTags(action string) bool {
	if _, ok := existingTagActions[action]; !ok {
		return false
	}
	for _, stmt := range a.policy.statements {
		if stmt.namesAction(action) && stmt.readsExistingTags(a.policy.variables) {
			return true
		}
	}
	return false
}

// readsExistingTags reports whether the statement reads existing object tags,
// through a condition key or, when variables are expanded, a policy variable
// in a condition value or resource.
func (stmt policyStatement) readsExistingTags(variables bool) bool {
	for _, cond := range stmt.conditions {
		if strings.HasPrefix(cond.key, existingObjectTagPrefix) {
			return true
		}
		for _, value := range cond.values {
			if variables && referencesExistingTags(value.text) {
				return true
			}
		}
	}
	if variables {
		for _, resource := range slices.Concat(stmt.Resource, stmt.NotResource) {
			if referencesExistingTags(resource) {
				return true
			}
		}
	}
	return false
}

// referencesExistingTags reports whether value has a policy variable naming an
// existing object tag.
func referencesExistingTags(value string) bool {
	for key, ok := range variableKeys(value) {
		if ok && strings.HasPrefix(key, existingObjectTagPrefix) {
			return true
		}
	}
	return false
}
