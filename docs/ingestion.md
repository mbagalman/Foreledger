# Import forecasts and actuals

[User guide](README.md) · [Concepts](concepts.md) · [API reference](api-reference.md)

Use nonempty pandas DataFrames. Each mapping key is a Foreledger field
and its value is the column in your frame. Omit mappings for columns
that already have the expected name.

| Field | Forecasts | Actuals | Input |
|---|---|---|---|
| `series_id` | Required | Required | Stable, nonblank identifier. `*` is reserved. |
| `target` | Required | Required | Date or timestamp of the observation |
| `value` | Required | Required | Finite numeric prediction or observation |
| `origin` | Column or scalar argument | Omit | Run timestamp |

Use dates, timestamps or ISO date strings. Convert numeric dates such
as `20260601` explicitly before import. Supply series IDs as strings to
preserve leading zeros. Use the same time convention in both frames.

## Save several origins at once

```python
import pandas as pd
from foreledger import ForecastArchive

archive = ForecastArchive("./weekly_demo", source_priority=["finance", "ops"])
weekly = pd.DataFrame(
    {
        "sku": ["A", "A", "A"],
        "issued": ["2026-06-01", "2026-06-01", "2026-06-08"],
        "week": ["2026-06-08", "2026-06-15", "2026-06-15"],
        "units": [95, 110, 104],
    }
)
saved = archive.ingest(
    weekly,
    mapping={"series_id": "sku", "origin": "issued", "target": "week", "value": "units"},
    model_id="demand",
    model_version="spring",
)
print(saved)
```

The first import writes three rows in two runs. Each target must be
unique within its run. A scalar `origin=` applies to the whole frame
and takes precedence over an origin column.

An identical replay skips the two runs. You can retry one series at a
time. Include **every target in each run**. A different set of targets
or values raises `IngestConflictError` by default. Use
`on_conflict="overwrite"` only to replace the complete run. Omitted
targets will disappear from its current view. For a new model version,
change `model_version` to retain both versions for comparison.

## Record observations and approval

Continue with the same archive.

```python
sales = pd.DataFrame(
    {
        "series_id": ["A", "A"],
        "target": ["2026-06-08", "2026-06-15"],
        "value": [96, 100],
    }
)
archive.register_actuals(sales, source="ops", recorded_at="2026-06-16")
archive.mark_official(series="A", target="2026-06-15", source="ops", recorded_at="2026-06-16")
correction = sales.iloc[[1]].assign(value=102)
archive.register_actuals(correction, source="ops", recorded_at="2026-06-17")
```

June 15 now has a latest value of 102 and an official value of 100.
To approve 102, call `mark_official` again with the June 17 timestamp.
You can also pass `official=True` when registering previously unapproved
observations.

The revision key is series, target, source and recorded time. Keep it
fixed for retries. Reusing a key with a different value raises
`ValidationError`. Omitting `recorded_at` records the current time on
each call. A late import with an older timestamp preserves history without
displacing a newer revision.

When feeds tie at the newest timestamp, equal values count once. For
different values, list **all competing sources** in `source_priority`,
highest priority first. Otherwise the latest value is ambiguous, the
conflict is logged and the affected forecasts count as missing on the
latest basis. Supply the same priority list whenever you reopen the archive.

## Import Nixtla cross-validation output

For a pandas frame named `cv_df`, use
`archive.ingest_nixtla(cv_df, model_id="AutoETS", model_version="spring")`.
The adapter reads `unique_id` as series, `ds` as target, `cutoff` as
origin and `AutoETS` as prediction. Set `value_column="prediction"` if
the forecast column has another name. Call once per model. Register
observed values separately, deduplicating repeated series and targets
across cutoffs for a single revision.

Next, [evaluate your forecasts](evaluation.md).
