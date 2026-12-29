---
'@aws-cdk-blocks/bb-kv-store': patch
---

`LegacyKVStore.get()` now honours `includeExpired`, returning an item past its TTL when asked, as `scan()` already did.
