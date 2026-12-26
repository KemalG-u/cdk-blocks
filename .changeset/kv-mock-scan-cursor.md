---
'@aws-cdk-blocks/bb-kv-store': patch
---

In local development, `KVStore.scan()` with a `cursor` no longer goes through every item to serve one page, and the first `scan()` after a write sorts faster, so paging through a large local store is much quicker.
