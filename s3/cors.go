package s3

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/SiaFoundation/s3d/s3/s3errs"
	"go.uber.org/zap"
)

const (
	maxCORSConfigurationSize  = 64 << 10 // 64 KiB
	maxCORSRequestHeaders     = 128
	maxCORSRequestHeadersSize = 8 << 10 // 8 KiB
	maxCORSRules              = 100
	maxCORSRuleID             = 255
)

var corsMethods = []string{http.MethodGet, http.MethodPut, http.MethodPost, http.MethodDelete, http.MethodHead}

// Validate checks the configuration against the rules S3 enforces.
func (c CORSConfiguration) Validate() error {
	if len(c.Rules) == 0 {
		return fmt.Errorf("CORS configuration must contain at least one rule: %w", s3errs.ErrMalformedXML)
	} else if len(c.Rules) > maxCORSRules {
		return s3errs.ErrInvalidRequest.WithDescription(fmt.Sprintf("The number of CORS rules should not exceed allowed limit of %d rules.", maxCORSRules))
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
		return s3errs.ErrInvalidRequest.WithDescription(fmt.Sprintf("CORS rule ID exceeds the maximum length of %d characters.", maxCORSRuleID))
	} else if r.MaxAgeSeconds != nil && *r.MaxAgeSeconds < 0 {
		return fmt.Errorf("MaxAgeSeconds must not be negative: %w", s3errs.ErrMalformedXML)
	}

	for _, method := range r.AllowedMethods {
		if !slices.Contains(corsMethods, method) {
			return s3errs.ErrInvalidRequest.WithDescription("Found unsupported HTTP method in CORS config. Unsupported method is " + method)
		}
	}
	for _, origin := range r.AllowedOrigins {
		if origin == "" {
			return fmt.Errorf("AllowedOrigin must not be empty: %w", s3errs.ErrMalformedXML)
		} else if strings.Count(origin, "*") > 1 {
			return s3errs.ErrInvalidRequest.WithDescription(`AllowedOrigin "` + origin + `" can not have more than one wildcard.`)
		}
	}
	for _, header := range r.AllowedHeaders {
		if header == "" {
			return fmt.Errorf("AllowedHeader must not be empty: %w", s3errs.ErrMalformedXML)
		} else if strings.Count(header, "*") > 1 {
			return s3errs.ErrInvalidRequest.WithDescription(`AllowedHeader "` + header + `" can not have more than one wildcard.`)
		}
	}
	for _, header := range r.ExposeHeaders {
		if strings.Contains(header, "*") {
			return s3errs.ErrInvalidRequest.WithDescription(`ExposeHeader "` + header + `" contains wildcard. We currently do not support wildcard for ExposeHeader.`)
		}
	}
	return nil
}

func parseCORSXML(body []byte) (CORSConfiguration, error) {
	d := xml.NewDecoder(bytes.NewReader(bytes.TrimPrefix(body, []byte("\ufeff"))))
	start, err := nextXMLElement(d)
	if err != nil {
		return CORSConfiguration{}, s3errs.ErrMalformedXML
	}
	var root tagXMLNode
	if err := d.DecodeElement(&root, &start); err != nil {
		return CORSConfiguration{}, s3errs.ErrMalformedXML
	} else if _, err := nextXMLElement(d); !errors.Is(err, io.EOF) {
		return CORSConfiguration{}, fmt.Errorf("content after the CORSConfiguration element: %w", s3errs.ErrMalformedXML)
	}

	if !validTagXMLNode(root, root.XMLName.Space) {
		return CORSConfiguration{}, fmt.Errorf("unexpected namespace or attribute: %w", s3errs.ErrMalformedXML)
	} else if root.XMLName.Local != "CORSConfiguration" || strings.TrimSpace(root.Text) != "" {
		return CORSConfiguration{}, fmt.Errorf("unexpected root element %q: %w", root.XMLName.Local, s3errs.ErrMalformedXML)
	}

	var config CORSConfiguration
	for _, node := range root.Children {
		if node.XMLName.Local != "CORSRule" || strings.TrimSpace(node.Text) != "" {
			return CORSConfiguration{}, fmt.Errorf("unknown CORSConfiguration element %q: %w", node.XMLName.Local, s3errs.ErrMalformedXML)
		}
		var rule CORSRule
		seen := make(map[string]bool)
		for _, child := range node.Children {
			if len(child.Children) != 0 || seen[child.XMLName.Local] {
				return CORSConfiguration{}, fmt.Errorf("unexpected or repeated CORSRule element %q: %w", child.XMLName.Local, s3errs.ErrMalformedXML)
			}
			switch child.XMLName.Local {
			case "ID":
				seen["ID"] = true
				rule.ID = child.Text
			case "AllowedOrigin":
				rule.AllowedOrigins = append(rule.AllowedOrigins, strings.TrimSpace(child.Text))
			case "AllowedMethod":
				rule.AllowedMethods = append(rule.AllowedMethods, child.Text)
			case "AllowedHeader":
				rule.AllowedHeaders = append(rule.AllowedHeaders, strings.TrimSpace(child.Text))
			case "ExposeHeader":
				rule.ExposeHeaders = append(rule.ExposeHeaders, child.Text)
			case "MaxAgeSeconds":
				seen["MaxAgeSeconds"] = true
				n, err := strconv.ParseInt(strings.TrimSpace(child.Text), 10, 32)
				if err != nil {
					return CORSConfiguration{}, fmt.Errorf("invalid MaxAgeSeconds %q: %w", child.Text, s3errs.ErrMalformedXML)
				}
				maxAge := int32(n)
				rule.MaxAgeSeconds = &maxAge
			default:
				return CORSConfiguration{}, fmt.Errorf("unknown CORSRule element %q: %w", child.XMLName.Local, s3errs.ErrMalformedXML)
			}
		}
		config.Rules = append(config.Rules, rule)
	}
	return config, nil
}

func matchCORSPattern(pattern, value string) bool {
	prefix, suffix, wildcard := strings.Cut(pattern, "*")
	if !wildcard {
		return pattern == value
	}
	return len(value) >= len(prefix)+len(suffix) && strings.HasPrefix(value, prefix) && strings.HasSuffix(value, suffix)
}

func (c CORSConfiguration) match(origin, method string, headers []string) (*CORSRule, string) {
	for i := range c.Rules {
		rule := &c.Rules[i]
		if !slices.Contains(rule.AllowedMethods, method) {
			continue
		} else if allowOrigin, ok := rule.allowsOrigin(origin); ok && rule.allowsHeaders(headers) {
			return rule, allowOrigin
		}
	}
	return nil, ""
}

func (r CORSRule) allowsHeaders(headers []string) bool {
	if len(headers) == 0 {
		return true
	}
	patterns := make([]string, len(r.AllowedHeaders))
	for i, pattern := range r.AllowedHeaders {
		patterns[i] = strings.ToLower(pattern)
	}
	for _, header := range headers {
		header = strings.ToLower(header)
		if !slices.ContainsFunc(patterns, func(pattern string) bool {
			return matchCORSPattern(pattern, header)
		}) {
			return false
		}
	}
	return true
}

func (r CORSRule) allowsOrigin(origin string) (string, bool) {
	for _, pattern := range r.AllowedOrigins {
		if pattern == "*" {
			return "*", true
		} else if matchCORSPattern(pattern, origin) {
			return origin, true
		}
	}
	return "", false
}

func corsRequestHeaders(values []string) ([]string, bool) {
	if len(values) == 0 {
		return nil, true
	}
	const tokenChars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!#$%&'*+-.^_`|~"
	size := len(values) - 1
	var headers []string
	for _, value := range values {
		size += len(value)
		if size > maxCORSRequestHeadersSize {
			return nil, false
		}
		for header := range strings.SplitSeq(value, ",") {
			header = strings.Trim(header, " \t")
			if header == "" {
				continue
			} else if strings.Trim(header, tokenChars) != "" || len(headers) == maxCORSRequestHeaders {
				return nil, false
			}
			headers = append(headers, header)
		}
	}
	return headers, true
}

func (s *s3) corsMiddleware(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		preflight := r.Method == http.MethodOptions
		var bucket string
		if origin != "" || preflight {
			var ok bool
			if bucket, ok = s.bucketFromHost(r.Host); !ok {
				bucket, _, _ = strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
			}
		}
		if origin == "" {
			w.Header().Add("Vary", "Origin")
			if preflight && bucket != "" {
				writeErrorResponse(w, r, s3errs.ErrBadRequestMissingOrigin)
				return
			}
			handler.ServeHTTP(w, r)
			return
		}

		var config *CORSConfiguration
		if bucket != "" {
			var err error
			config, err = s.backend.BucketCORSConfiguration(r.Context(), bucket)
			if err != nil {
				s.logger.Warn("failed to read bucket CORS configuration", zap.String("bucket", bucket), zap.Error(err))
				w.Header().Add("Vary", "Origin")
				if preflight {
					writeErrorResponse(w, r, s3errs.ErrInternalError)
					return
				}
				handler.ServeHTTP(w, r)
				return
			}
		}
		if config == nil {
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, POST, DELETE, HEAD")
			// the "*" wildcard does not authorize the Authorization header used
			// by AWS SigV4 signing, so it must be listed explicitly.
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, *")
			w.Header().Set("Access-Control-Expose-Headers", "ETag")
			w.Header().Set("Access-Control-Max-Age", "86400")
			if preflight {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			handler.ServeHTTP(w, r)
			return
		}

		method := r.Method
		var headers []string
		if preflight {
			w.Header().Add("Vary", "Origin, Access-Control-Request-Headers, Access-Control-Request-Method")
			method = r.Header.Get("Access-Control-Request-Method")
			if method == "" {
				writeErrorResponse(w, r, s3errs.ErrAccessForbidden)
				return
			}
			var ok bool
			headers, ok = corsRequestHeaders(r.Header.Values("Access-Control-Request-Headers"))
			if !ok {
				writeErrorResponse(w, r, s3errs.ErrAccessForbidden)
				return
			}
		} else {
			w.Header().Add("Vary", "Origin")
		}

		rule, allowOrigin := config.match(origin, method, headers)
		if rule != nil {
			w.Header().Set("Access-Control-Allow-Origin", allowOrigin)
			if allowOrigin != "*" {
				w.Header().Set("Access-Control-Allow-Credentials", "true")
			}
			w.Header().Set("Access-Control-Allow-Methods", strings.Join(rule.AllowedMethods, ", "))
			if len(headers) != 0 {
				w.Header().Set("Access-Control-Allow-Headers", strings.Join(headers, ", "))
			}
			if len(rule.ExposeHeaders) != 0 {
				w.Header().Set("Access-Control-Expose-Headers", strings.Join(rule.ExposeHeaders, ", "))
			}
			if rule.MaxAgeSeconds != nil {
				w.Header().Set("Access-Control-Max-Age", strconv.Itoa(int(*rule.MaxAgeSeconds)))
			}
		}
		if preflight {
			if rule == nil {
				writeErrorResponse(w, r, s3errs.ErrAccessForbidden)
			} else {
				w.WriteHeader(http.StatusOK)
			}
			return
		}
		handler.ServeHTTP(w, r)
	})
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

	body, err := readDigestedBody(r, true)
	if err != nil {
		return err
	} else if len(body) > maxCORSConfigurationSize {
		return s3errs.ErrMalformedXML
	}
	config, err := parseCORSXML(body)
	if err != nil {
		return err
	} else if err := config.Validate(); err != nil {
		return err
	}

	return s.backend.PutBucketCORS(r.Context(), access.bucketID, config)
}

// getBucketCORS handles GET Bucket cors requests.
//
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetBucketCors.html
func (s *s3) getBucketCORS(w http.ResponseWriter, r *http.Request, access *bucketAccess) error {
	s.logger.Debug("getting bucket CORS configuration", zap.String("bucket", access.bucket))

	config, err := s.backend.GetBucketCORS(r.Context(), access.bucketID)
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

	if err := s.backend.DeleteBucketCORS(r.Context(), access.bucketID); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
