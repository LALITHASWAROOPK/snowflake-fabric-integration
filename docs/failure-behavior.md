# Failure behavior

| Condition | Current behavior |
|---|---|
| Missing source file / wrong size | Fail before destination snapshot commit |
| Partial copied file | Temporary file; verify before atomic local rename |
| Copied but not committed | Next run verifies/reuses bytes |
| Commit completed, caller interrupted | Snapshot summary is the checkpoint; retry reconciles against it |
| Existing copy corrupted | Fail, never overwrite silently |
| Another local writer | Exclusive lock rejects it |
| Process killed while holding lock | Lock remains; operator must investigate before removal |
| Source identity differs | Reject foreign source |
| Snapshot parent history unavailable | Require explicit rebaseline design |
| Schema/partition change | Reject, no implicit migration |
| Row-level delete files | Reject, no partial interpretation |
| Downstream SQL/conversion error | Outside this local example; validate independently |

The implementation reconciles current state, not a change-event log. It cannot
promise delivery of every intermediate source snapshot. Keep source metadata and
files pinned/retained for the duration of a run. No physical file cleanup is included.
