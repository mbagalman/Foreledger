# How Foreledger scores forecasts

[User guide](README.md) · [Quick start](quickstart.md) · [API reference](api-reference.md)

## From a forecast to a score

Suppose you predict sales for the same Monday twice.

| Series | Origin | Target | Horizon | Forecast | Actual | Absolute error |
|---|---|---|---:|---:|---:|---:|
| Store A | June 1 | June 15 | 14 days | 110 | 100 | 10 |
| Store A | June 8 | June 15 | 7 days | 104 | 100 | 4 |

The **series** identifies what you measure. The **origin** is when the
prediction was made. The **target** is when the predicted quantity applies.
The **horizon** is target minus origin in whole days. For weekly forecasts
use `7`, `14`, `21`. Monthly horizons vary with the dates. A difference
of 36 hours is invalid.

Each observation (an **actual**) matches by series and target timestamp.
Both forecasts above use the same observation. An accuracy curve groups
errors by horizon, so these errors contribute to different points.

## What identifies a run?

A run contains all targets for one model, version, origin and series.
One call can save many runs. Model names and versions are labels you choose.
Foreledger treats `"2.1"` and `"2.10"` as distinct strings. It never chooses
a version for you. Omitting both model filters pools the matching forecasts
across models and versions.

## Which time matters?

| Question | Field or option |
|---|---|
| When was the forecast issued? | `origin`, filtered by `period` or `as_of()` |
| When did the predicted event occur? | `target` |
| When did the forecast enter the archive? | `ingested_at` |
| Which revision of an actual is newest? | Greatest `recorded_at` |

Use one time convention across feeds. Foreledger drops timezone information
while preserving local clock time. Convert your inputs to a common zone
before passing them in. A date alone means 00:00:00.

`archive.as_of("2026-06-01")` includes a June 1 midnight origin and
excludes a June 1 noon origin. To include noon, use
`archive.as_of("2026-06-01 12:00")`. Targets may be later than the cutoff.

The result reflects current forecasts. A June 1 run added or replaced on
June 10 appears when you query June 1 afterward. You cannot use this
method to reconstruct the information available on June 1 or the actuals
known then.

## Which actual should I use?

- **Latest** uses the newest revision for each series and target. Historical
  scores may change when corrections arrive.
- **Official** uses only the revision explicitly approved for each series
  and target. Approval persists until you change it.
- **Official with latest fallback** uses approved values wherever possible
  and reports the number of gaps filled from latest.

Read the [ingestion guide](ingestion.md) for revisions and the
[evaluation guide](evaluation.md) for coverage and missing values.
