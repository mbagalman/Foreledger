# Troubleshooting

[User guide](README.md) · [API reference](api-reference.md) · [Archive management](archive-management.md)

## Why is my score missing or unexpected?

1. Check `archive.list_models()` for the exact model and version labels,
   origin range and series count. Confirm that you opened the intended path.
2. Check the horizon in **days**. Use `7` for a week. The `period` filter
   applies to origins. Date-only endpoints mean midnight.
3. Inspect `result.status`, `result.n` and `result.n_missing_actuals`.
   Zero matches and zero missing actuals suggest an empty forecast scope.
   For missing observations, check series IDs and exact target timestamps.
4. If latest works but official does not, check approvals. If latest has
   gaps, check the conflict log for tied feeds. List every conflicting
   source in priority order when opening the archive.
5. If `n` is positive but the score is `insufficient`, try MAE. MAPE
   needs nonzero actuals. MASE needs variation across targets for the same series and model version.
   For custom metrics, check application logs for exceptions and timeouts.

See [evaluation](evaluation.md) for comparing coverage and interpreting
deltas. A missing delta can mean no champion was chosen for that model
or that one of the two scores is unavailable.

## Which errors can I retry?

All named exceptions below are available from `foreledger` and inherit
from `ForecastArchiveError`. Catch specific exceptions first.

| Exception | What to do |
|---|---|
| `ValidationError` | Check the [input fields](ingestion.md), mapping direction, timestamps, finite values, duplicate keys and query arguments. Give a corrected actual a new revision timestamp. |
| `IngestConflictError` | Check whether you intended a new version or a correction. Only overwrite with the complete replacement run. |
| `OfficialConflictError` | The batch would change an existing approval. Register the revision without approval, then use `mark_official` for the intended target. |
| `UnknownMetricError` | Check the name and register custom metrics on this handle. |
| `StoreLockTimeout` | Wait for the other writer to finish and retry. Leave the lock file in place. |
| `ReconciliationConflict` | Retry the audit once concurrent writes settle. |
| `ReconciliationError` | Preserve the archive and report the mismatch with the package version and reproduction steps. |
| `StoreFormatError` | Check the path and package version. For suspected corruption, stop writes, preserve the directory and verify a separate backup. |

## Did my write already commit?

Two exceptions specifically indicate that data **is already visible**.

- `PartialCommitError` means final integrity bookkeeping failed. Reopen
  the archive or retry the exact write to complete bookkeeping.
- `ConflictLogError` means the conflict audit could not be written.
  Restore write access to the log. The next successful registration
  writes pending entries.

For an actuals retry, reuse the original `source` and `recorded_at`.
If you omitted the timestamp, repeating the call creates a new revision.
Avoid sending a replacement forecast merely because a write raised an
exception.
