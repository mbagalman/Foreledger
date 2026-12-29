# Manage a local archive

[User guide](README.md) · [API reference](api-reference.md) · [Troubleshooting](troubleshooting.md)

## Open or reopen

```python
from foreledger import ForecastArchive

archive = ForecastArchive("./forecast_demo")
print(archive.list_models())
print(archive.champions())
```

Use a new directory, an empty one or an existing Foreledger archive.
A relative path starts at the process’s working directory. Use an absolute
path when scheduled jobs run from different directories. Opening an
unrelated nonempty directory raises `StoreFormatError`.

Model data, approvals and champion choices persist. Supply your
`source_priority`, custom log location and metric timeout when reopening,
and register any custom metrics again.

## Read the current data

Use `archive.as_of(cutoff)` to export current forecast rows through
an origin timestamp. Use `archive.drill(...)` for matched observations.
For example, continue the quick start with

```python
current = archive.as_of("2026-06-01")
print(current[["series_id", "model_version", "target", "value"]])
```

**Reading every Parquet file can double-count forecasts.** Replacing a
run keeps its previous rows on disk. A file scan can also include writes
that never committed. The actuals files contain revisions, and official
choices are stored separately. Use the library to select visible rows
before exporting them.

## Coordinate jobs

Writers to the same store take turns under a lock. Each query reads
a consistent snapshot. Two successive queries can see different data
if another job writes between them. For a reproducible multi-query
report, coordinate a pause in writes or query a complete backup.
See [troubleshooting](troubleshooting.md) for lock timeouts.

## Back up and upgrade

1. Pause writers and wait for running writes to finish.
2. Copy the entire archive directory, including metadata and hidden files.
   Save any external conflict log separately. Preserve modification times
   because routine integrity checks use them.
3. Open the copy with the same configuration, register your custom
   metrics and run `reconcile()`. Keep the original backup unchanged
   by verifying a working copy when testing an upgrade.

The current format is 3. Opening a format 1 or 2 archive upgrades it
automatically. Keep a pre-upgrade backup if older applications still
need the archive. Older readers reject newer formats. Avoid mixing
incompatible versions against the same directory.

## Verify integrity

Routine checks use file presence, size and modification time. For a
deeper audit, run `archive.reconcile()`. It checks committed file hashes
and compares cached scores with a fresh calculation. Success returns
`None`. A missing or stale summary can be rebuilt automatically.

`archive.rebuild_summary()` refreshes the score cache manually. It cannot
repair damaged forecast or actuals files. Preserve the archive and
investigate any integrity error before continuing.
