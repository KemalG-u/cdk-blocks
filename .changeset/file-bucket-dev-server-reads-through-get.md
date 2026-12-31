---
'@aws-cdk-blocks/bb-file-bucket': patch
---

The local dev file server now reads objects through `FileBucket.get()` instead of reading the mock's files itself. A download URL for a key that is only a directory of the mock's storage (`dir` when `dir/x.txt` exists) now returns 404; before, it ended the dev server process with an uncaught `EISDIR`. Two other local answers change: a `versionId` added by hand to the URL of a bucket that is not versioned returns the current object instead of 404, and a download for a bucket that is not registered returns 500, as an upload does.
