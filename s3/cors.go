package s3

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/SiaFoundation/s3d/s3/s3errs"
	"go.uber.org/zap"
)

const (
	maxCORSRules  = 100
	maxCORSRuleID = 255
)

var corsMethods = []string{http.MethodGet, http.MethodPut, http.MethodPost, http.MethodDelete, http.MethodHead}

// Types related to bucket CORS routes
type (
	// CORSConfiguration is the S3 bucket CORS configuration document.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketCors.html
	CORSConfiguration struct {
		XMLName xml.Name `xml:"CORSConfiguration"`
		// Xmlns is omitempty because the configuration is also marshaled for
		// persistence, where the namespace attribute is left out.
		Xmlns string     `xml:"xmlns,attr,omitempty"`
		Rules []CORSRule `xml:"CORSRule"`
	}

	// CORSRule is a single CORS rule.
	//
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_CORSRule.html
	CORSRule struct {
		ID             string   `xml:"ID,omitempty"`
		AllowedOrigins []string `xml:"AllowedOrigin"`
		AllowedMethods []string `xml:"AllowedMethod"`
		AllowedHeaders []string `xml:"AllowedHeader"`
		ExposeHeaders  []string `xml:"ExposeHeader"`
		MaxAgeSeconds  *int     `xml:"MaxAgeSeconds,omitempty"`
	}
)

// Validate checks the configuration against the rules S3 enforces.
func (c CORSConfiguration) Validate() error {
	if len(c.Rules) == 0 || len(c.Rules) > maxCORSRules {
		return fmt.Errorf("CORS configuration must contain between 1 and %d rules: %w", maxCORSRules, s3errs.ErrMalformedXML)
	}
	for _, rule := range c.Rules {
		if err := rule.validate(); err != nil {
			return err
		}
	}
	return nil
}

func (r CORSRule) validate() error {
	if len(r.AllowedOrigins) == 0 {
		return fmt.Errorf("CORS rule must specify an AllowedOrigin: %w", s3errs.ErrMalformedXML)
	} else if len(r.AllowedMethods) == 0 {
		return fmt.Errorf("CORS rule must specify an AllowedMethod: %w", s3errs.ErrMalformedXML)
	} else if utf8.RuneCountInString(r.ID) > maxCORSRuleID {
		return fmt.Errorf("CORS rule ID must not exceed %d characters: %w", maxCORSRuleID, s3errs.ErrMalformedXML)
	} else if r.MaxAgeSeconds != nil && *r.MaxAgeSeconds < 0 {
		return fmt.Errorf("MaxAgeSeconds must not be negative: %w", s3errs.ErrMalformedXML)
	}

	for _, method := range r.AllowedMethods {
		if !slices.Contains(corsMethods, method) {
			return fmt.Errorf("unsupported AllowedMethod %q: %w", method, s3errs.ErrMalformedXML)
		}
	}
	for _, origin := range r.AllowedOrigins {
		if strings.Count(origin, "*") > 1 {
			return fmt.Errorf("AllowedOrigin %q may contain at most one wildcard: %w", origin, s3errs.ErrMalformedXML)
		}
	}
	for _, header := range r.AllowedHeaders {
		if strings.Count(header, "*") > 1 {
			return fmt.Errorf("AllowedHeader %q may contain at most one wildcard: %w", header, s3errs.ErrMalformedXML)
		}
	}
	return nil
}

// routeBucketCORS routes the ?cors bucket subresource.
func (s *s3) routeBucketCORS(r *http.Request) (operation, error) {
	switch r.Method {
	case http.MethodPut:
		return operation{action: actionPutBucketCORS, serve: s.putBucketCORS}, nil
	case http.MethodGet:
		return operation{action: actionGetBucketCORS, serve: s.getBucketCORS}, nil
	case http.MethodDelete:
		// S3 has no separate action for deleting the configuration
		return operation{action: actionPutBucketCORS, serve: s.deleteBucketCORS}, nil
	default:
		return operation{}, s3errs.ErrMethodNotAllowed
	}
}

// putBucketCORS handles PUT Bucket cors requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketCors.html
func (s *s3) putBucketCORS(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	s.logger.Debug("putting bucket CORS configuration", zap.String("bucket", access.bucket))

	var config CORSConfiguration
	if err := decodeDigestedXMLBody(r, true, &config); err != nil {
		return err
	}
	if err := config.Validate(); err != nil {
		return err
	}

	return s.backend.PutBucketCors(r.Context(), access.bucketID, config)
}

// getBucketCORS handles GET Bucket cors requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketCors.html
func (s *s3) getBucketCORS(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	s.logger.Debug("getting bucket CORS configuration", zap.String("bucket", access.bucket))

	config, err := s.backend.GetBucketCors(r.Context(), access.bucketID)
	if err != nil {
		return err
	}
	return writeXMLResponse(w, http.StatusOK, CORSConfiguration{
		Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/",
		Rules: config.Rules,
	})
}

// deleteBucketCORS handles DELETE Bucket cors requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteBucketCors.html
func (s *s3) deleteBucketCORS(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	s.logger.Debug("deleting bucket CORS configuration", zap.String("bucket", access.bucket))

	if err := s.backend.DeleteBucketCors(r.Context(), access.bucketID); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
