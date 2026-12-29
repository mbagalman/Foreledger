# Foreledger Python API

[User guide](README.md)

Import `ForecastArchive` and the result and exception classes directly
from `foreledger`. The module also exports `__version__` (package version)
and `FORMAT_VERSION` (archive format). Methods below belong to an archive
instance. A `*` in a signature starts keyword-only arguments.

[Open](#forecastarchive) · [Write forecasts](#ingest) · [Actuals](#register_actuals) ·
[Score](#accuracy_at_horizon) · [Compare](#compare_models) ·
[Inspect](#as_of) · [Metrics](#register_metric) · [Maintenance](#maintenance) ·
[Errors](#exceptions)

## ForecastArchive

```text
ForecastArchive(store, backend="duckdb", source_priority=None, error_log=None,
                metric_timeout=10.0) -> ForecastArchive
```

| Argument | Meaning |
|---|---|
| `store` | String or `Path` to a new directory, empty directory or existing archive. Opening an older store can migrate it. |
| `backend` | The supported engine is `"duckdb"`. |
| `source_priority` | Ordered list of feed labels, highest first. Include all competing sources to resolve differing values tied at the latest timestamp. |
| `error_log` | String or `Path` for unresolved actuals conflicts. Defaults to `error_log.txt` in the archive. |
| `metric_timeout` | Seconds to wait per custom metric evaluation. Built-ins are exempt. |

Invalid options can raise `ValidationError`. See [archive management](archive-management.md)
for compatibility, backups and concurrent access.

## ingest

```text
ingest(frame, mapping=None, *, model_id, model_version, origin=None,
       on_conflict="error") -> IngestResult
```

Save a batch atomically. Supply a pandas DataFrame with `series_id`,
`target`, `value` and either an `origin` column or a scalar `origin`
argument. The scalar applies to every row. `mapping` translates canonical
names to input column names, for example `{"value": "yhat"}`.
`model_id` and `model_version` are required nonempty strings.

A run groups targets by model, version, origin and series. An identical
run is skipped. Changed content raises `IngestConflictError` unless
`on_conflict="overwrite"` replaces that entire run in the current view.
See [ingestion](ingestion.md) for validation and examples.

### IngestResult

| Integer attribute | Count |
|---|---|
| `n_rows` | Newly written forecast rows |
| `n_runs_written` | Runs written, including replacements |
| `n_runs_skipped` | Identical runs skipped |
| `n_runs_superseded` | Prior runs replaced |

## ingest_nixtla

```text
ingest_nixtla(cv_frame, *, model_id, model_version, value_column=None,
              on_conflict="error") -> IngestResult
```

Accepts a pandas cross-validation frame with `unique_id`, `ds`, `cutoff`
and one forecast column named by `value_column` (defaults to `model_id`).
The other parameters, exceptions and result match [ingest](#ingest).

## register_actuals

```text
register_actuals(frame, mapping=None, *, source=None, official=False,
                 recorded_at=None) -> None
```

Append model-independent observations from a pandas frame with
`series_id`, `target` and `value`. Use the same mapping direction as
`ingest`. The feed label `source` defaults to `"default"`. The batch
timestamp `recorded_at` defaults to now. Supply both explicitly for
repeatable imports.

Replaying the same series, target, source, timestamp and value is safe.
Changing the value under that key raises `ValidationError`.
`official=True` also approves the rows. A conflicting existing approval
raises `OfficialConflictError` before the batch is written.

## mark_official

```text
mark_official(*, series, target, source=None, recorded_at=None) -> None
```

Approve or change the approved observation for a series ID and target.
Optional feed and timestamp filters narrow the registered revisions.
The newest matching revision wins. No match or conflicting values at
the newest matching timestamp raise `ValidationError`.

## Accuracy filters

| Parameter | Meaning |
|---|---|
| `h`, `horizons` | An integer day count or a sequence of day counts, respectively. Omit `horizons` for all observed horizons in scope. |
| `metric` | `"MAE"`, `"RMSE"`, `"MAPE"`, `"MASE"` or a registered name. See [metric definitions](evaluation.md#choose-a-metric). |
| `basis` | `"latest"` for the most recent revision (unresolved ties count as missing) or `"official"` for approved observations only. |
| `fallback` | With official basis, `"latest"` fills missing approvals where possible. Default `None` leaves gaps. |
| `model_id`, `model_version` | Exact string filters. Omitted dimensions are pooled. |
| `series` | One ID, a sequence of IDs or `None` for all series. |
| `period` | Inclusive `(start, end)` on origins. Either endpoint may be `None`. Date-only endpoints mean midnight. |

## accuracy_at_horizon

```text
accuracy_at_horizon(h, metric="MAE", basis="latest", fallback=None,
                    model_id=None, model_version=None, series=None,
                    period=None) -> AccuracyResult
```

Compute one score over the matching forecast and actual pairs.

### AccuracyResult

| Attribute | Meaning |
|---|---|
| `metric`, `horizon`, `basis` | Metric name, day count and actuals basis |
| `status` | `"ok"` for full coverage, `"partial"` for a score with missing actuals, `"insufficient"` when no score is available |
| `value` | Float or `None` if insufficient |
| `n` | Matched forecast/actual pairs, including zero actuals excluded by MAPE |
| `n_missing_actuals` | Forecasts lacking a usable actual |
| `fallback_used`, `n_fallback` | Whether fallback supplied any observations and how many matches used it |
| `served_from` | `"summary"` for a cached score or `"raw"` for an on-demand calculation |
| `ok` | Boolean property, true for both `"ok"` and `"partial"` |

## accuracy_curve

```text
accuracy_curve(metric="MAE", basis="latest", fallback=None, horizons=None,
               model_id=None, model_version=None, series=None,
               period=None) -> AccuracyCurve
```

### AccuracyCurve

`metric` and `basis` identify the query. `points` is a tuple of
`AccuracyResult` objects, one per horizon. Use `len(curve)` or iterate
over the curve directly.

- `curve.to_frame()` returns a pandas DataFrame with `horizon`, `metric`,
  `basis`, `status`, `value`, `n`, `n_missing_actuals` and `n_fallback`.
- `curve.plot(ax=None)` plots usable points and returns the supplied or
  newly created matplotlib axes. Install `matplotlib` separately to plot.

## compare_models

```text
compare_models(h, models, metric="MAE", basis="latest", fallback=None,
               champion=None, series=None, period=None) -> pandas.DataFrame
```

`models` is a sequence of `(model_id, model_version)` string pairs.
`champion` accepts one such pair or a mapping from model IDs to versions
to override saved choices for this query.

Each row contains `model_id`, `model_version`, `horizon`, `metric`,
`basis`, `status`, `value`, `n`, `champion_version`, `is_champion` and
`delta_vs_champion`. The delta is score minus champion score for the same
model, missing without a champion or two usable scores. Partial scores
can produce deltas. Filters are shared but matched observations may
differ. Use [drill](#drill) to inspect them and [accuracy_at_horizon](#accuracy_at_horizon)
for missing and fallback counts.

## compare_curve

```text
compare_curve(models, metric="MAE", basis="latest", fallback=None,
              champion=None, horizons=None, series=None,
              period=None) -> pandas.DataFrame
```

Returns the same columns as `compare_models` for each pair and horizon.
By default the horizons span the requested models in scope.

## Champion settings

```text
set_champion(model_id, model_version) -> None
champions() -> dict[str, str]
```

Save one reference version per model. Setting it again replaces the
previous choice. `champions()` returns the saved mapping or an empty
dictionary. These settings affect comparison labels and deltas.

## as_of

```text
as_of(origin, model_id=None, model_version=None, series=None) -> pandas.DataFrame
```

Return current forecasts with origin at or before the cutoff timestamp.
A date means midnight. Later imports or replacements of earlier runs are
visible. See [time semantics](concepts.md#which-time-matters).

Columns are `model_id`, `model_version`, `series_id`, `origin`, `target`,
`value`, `horizon` and `ingested_at`.

## drill

```text
drill(summary_cell) -> pandas.DataFrame
```

Pass a mapping with `model_id`, `model_version` and `horizon`.
Optional keys are `series_id` (one series, default all), `basis`
(default `"latest"`, also accepted as `actual_basis`), `fallback`
and `period_range` (the same origin bounds as `period`). Include these
explicitly when reproducing a filtered query.

Returns matched pairs only, with `model_id`, `model_version`, `series_id`,
`origin`, `target`, `horizon`, `value` (forecast), `actual_value` and
`is_fallback`. The metric itself is calculated separately.

## list_models

```text
list_models() -> pandas.DataFrame
```

One row per current `model_id` and `model_version` with `n_rows`,
`n_series`, `first_origin`, `last_origin`, `first_target`, `last_target`
and `is_champion`.

## register_metric

```text
register_metric(name, fn, summarizable=True) -> None
```

Register a trusted callable `fn(forecast, actual)` on this handle.
It takes aligned NumPy arrays and returns a scalar. An empty name or
attempt to replace a built-in raises `ValidationError`. Set `summarizable`
to `False` for query-time evaluation only. See the [custom metric example](evaluation.md#add-a-custom-metric)
for ordering, timeout and failure behavior.

## Maintenance

```text
rebuild_summary() -> None
reconcile() -> None
```

`rebuild_summary` refreshes cached scores from the archive.
`reconcile` audits committed file hashes and checks cached results
against recalculated scores. It rebuilds a stale or absent cache.
A mismatch raises `ReconciliationError`. Concurrent writes can cause
`ReconciliationConflict`, which is safe to retry.

## Exceptions

`ForecastArchiveError` is the base for Foreledger exceptions.
Invalid frames and query arguments can raise `ValidationError`.
Unknown metrics raise `UnknownMetricError`. Archive access can raise
`StoreFormatError` or `StoreLockTimeout`. After `PartialCommitError`
or `ConflictLogError`, the data has committed. Consult the
[exception and retry guide](troubleshooting.md) before retrying writes.
