---
'@aws-cdk-blocks/admin-ui': patch
'@aws-cdk-blocks/auth-common': patch
'@aws-cdk-blocks/bb-agent': patch
'@aws-cdk-blocks/bb-app-setting': patch
'@aws-cdk-blocks/bb-async-job': patch
'@aws-cdk-blocks/bb-auth': patch
'@aws-cdk-blocks/bb-cron-job': patch
'@aws-cdk-blocks/bb-database': patch
'@aws-cdk-blocks/bb-file-bucket': patch
'@aws-cdk-blocks/bb-knowledge-base': patch
'@aws-cdk-blocks/bb-realtime': patch
'@aws-cdk-blocks/core': patch
'@aws-cdk-blocks/create-blocks-app': patch
'@aws-cdk-blocks/hosting': patch
'aws-cdk-blocks': patch
---

Removed internal code that never ran or that nothing read: unused functions, fields, imports, test helpers and lint directives. Behaviour and the public API are unchanged.
