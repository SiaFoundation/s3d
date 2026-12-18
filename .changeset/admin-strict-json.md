---
default: patch
---

# Enforce strict JSON in admin requests

Admin requests, including `POST /users` and `POST /keys`, now return 400 for unknown, miscapitalized or duplicate fields, explicit nulls, invalid UTF-8 or trailing data. Use the documented field names and omit unused optional fields. Bucket policies still use the S3 policy parser.
