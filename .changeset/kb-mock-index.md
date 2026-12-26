---
'@aws-cdk-blocks/bb-knowledge-base': patch
---

In local development, `KnowledgeBase.retrieve()` now looks up only the chunks that contain a word of the query instead of scoring every chunk, and the index takes less memory. Results, scores and order are unchanged, and a query word that occurs in well over 100,000 chunks no longer fails with `RangeError: Maximum call stack size exceeded`.
