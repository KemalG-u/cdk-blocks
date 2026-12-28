---
'@aws-cdk-blocks/bb-file-bucket': patch
---

`put()` now rejects user metadata over 2 KB, non-ASCII metadata values and invalid metadata keys with `ValidationFailed` in both local dev and AWS. The keys and values together may be at most 2,048 bytes in UTF-8, each key must be an HTTP header token, and each value must be printable US-ASCII (or tab). Previously the local mock stored such metadata while S3 rejected it with `MetadataTooLarge` or the request failed with `ERR_INVALID_CHAR`.
