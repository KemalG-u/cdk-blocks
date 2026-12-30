---
'@aws-cdk-blocks/bb-agent': minor
'aws-cdk-blocks': minor
---

`Agent` gets opt-in durable headless runs: with the new `runs` option, `submit()` starts a turn that nobody streams, scoped to an optional `owner` and retried on a resubmit after an infrastructure failure, checked by an optional `runs.checkOutput` that can mark a finished run as failed, paused with status `waiting` when a tool asks for approval until `resolveRun()` answers or `runs.waitForApproval` expires the request, and `getRun()`, `waitForRun()`, `cancelRun()` and `listRuns()` read, wait for, stop or list runs from any request, with `output` typed from `runs.outputSchema` and the run types exported from `aws-cdk-blocks`.
