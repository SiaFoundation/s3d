package s3

import "encoding/xml"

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
