---
default: patch
---

# Reject unknown fields and trailing JSON in admin requests, including user and key creation

A misspelled field used to be silently ignored, so a lifecycle rule with a typo in its filter could expire every object in the bucket. Clients that send extra fields, for example to `POST /users` or `POST /keys`, now get a 400 and must remove them.
