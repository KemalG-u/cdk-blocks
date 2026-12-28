---
'@aws-cdk-blocks/bb-kv-store': patch
---

KVStore now rejects, with `ValidationFailedException`, values DynamoDB refuses: Sets of mixed types, numbers below 1E-130, and numbers with more than 38 significant digits. Before, these failed on AWS as a 500, and the mock stored them.
