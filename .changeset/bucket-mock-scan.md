---
'@aws-cdk-blocks/bb-file-bucket': patch
---

In local development, `FileBucket.scan({ prefix })` now reads only the folders that can match the prefix, a scan you stop early no longer reads the whole bucket first, and scanning a folder with a very large number of files, counting its subfolders, no longer fails with `Maximum call stack size exceeded`.
