# Compare two forecast versions

[User guide](README.md)

Run the Python blocks in order in one script or notebook. You’ll forecast
two products, correct their sales figures and decide whether the new
version reduced one-day error. Start in a directory without an existing
`forecast_demo` archive. For a shorter example, see the
[README](../README.md#quick-start).

## 1. Install

Use Python 3.11 or later. In your terminal, run

```bash
python -m pip install foreledger
```

## 2. Open a local archive

```python
import pandas as pd

from foreledger import ForecastArchive

archive = ForecastArchive("./forecast_demo")
```

Foreledger creates the directory on first use. Opening the same path
again reuses your data. See [archive management](archive-management.md)
before opening an older archive.

## 3. Save the forecasts

The **origin** is June 1, when both versions made their predictions.
The **targets** are June 2 and 3. These are horizons of one and two days.
The mapping connects Foreledger’s field names to our sales columns.

```python
predictions = pd.DataFrame(
    {
        "sku": ["A-100", "A-100", "B-200", "B-200"],
        "date": pd.to_datetime(["2026-06-02", "2026-06-03"] * 2),
        "yhat": [105.2, 107.9, 51.0, 49.5],
    }
)

archive.ingest(
    predictions,
    mapping={"series_id": "sku", "target": "date", "value": "yhat"},
    model_id="prophet",
    model_version="2.1",
    origin="2026-06-01",  # the run date; or map an origin column instead
)
```

Keep the model name and change the version label to save the challenger
alongside the original forecasts.

```python
challenger = predictions.assign(yhat=[103.8, 108.4, 50.1, 49.0])
archive.ingest(
    challenger,
    mapping={"series_id": "sku", "target": "date", "value": "yhat"},
    model_id="prophet",
    model_version="2.2",
    origin="2026-06-01",
)
```

For other column layouts, Nixtla data or corrections, see
[ingestion](ingestion.md).

## 4. Record sales and a correction

Both versions share the same actuals. Supply a fixed `recorded_at`
so a retry represents the same observation.

```python
actuals = pd.DataFrame(
    {
        "sku": ["A-100", "A-100", "B-200", "B-200"],
        "date": pd.to_datetime(["2026-06-02", "2026-06-03"] * 2),
        "value": [101.0, 109.5, 50.2, 48.8],
    }
)

archive.register_actuals(
    actuals,
    mapping={"series_id": "sku", "target": "date"},
    source="warehouse",
    recorded_at="2026-06-04",
)
```

On June 10 the warehouse corrects the June 2 sales for both products.
A later timestamp preserves the earlier figures and changes the latest scores.

```python
corrected = actuals.assign(value=[101.4, 109.5, 50.0, 48.8])
archive.register_actuals(
    corrected,
    mapping={"series_id": "sku", "target": "date"},
    source="warehouse",
    recorded_at="2026-06-10",
)
```

Finance approves only the June 2 number for A-100. Later routine
registrations leave that approval in place.

```python
signed_off = pd.DataFrame(
    {
        "sku": ["A-100"],
        "date": pd.to_datetime(["2026-06-02"]),
        "value": [101.4],
    }
)
archive.register_actuals(
    signed_off,
    mapping={"series_id": "sku", "target": "date"},
    source="finance",
    recorded_at="2026-06-15",
    official=True,
)
```

## 5. Measure mean absolute error

```python
result = archive.accuracy_at_horizon(1, metric="MAE", model_id="prophet", model_version="2.1")
print(round(result.value, 2), result.n, result.n_missing_actuals, result.status)

curve = archive.accuracy_curve(metric="MAE", model_id="prophet", model_version="2.1")
print(curve.to_frame())  # one row per horizon
```

For version 2.1 the one-day errors are 3.8 and 1.0 units. Their mean is
**2.40**. The two-day MAE is **1.15**. Each horizon has two matched
forecasts (`n=2`) and full coverage (`status="ok"`).

### What if we score only approved sales?

```python
strict = archive.accuracy_at_horizon(1, basis="official", model_id="prophet", model_version="2.1")
print(strict.status, strict.n, strict.n_missing_actuals)

filled = archive.accuracy_at_horizon(
    1,
    basis="official",
    fallback="latest",
    model_id="prophet",
    model_version="2.1",
)
print(round(filled.value, 2), filled.n_fallback)
```

The first line prints `partial 1 1`. Only A-100 has an official value.
The second prints `2.4 1` because the latest value fills one gap for B-200.

## 6. Compare versions

```python
archive.set_champion("prophet", "2.1")  # one champion per model_id

table = archive.compare_models(
    1,
    [("prophet", "2.1"), ("prophet", "2.2")],
    metric="MAE",
)
print(table[["model_version", "value", "n", "status", "delta_vs_champion"]])
```

Version 2.2 scores **1.25**, down from **2.40**. The delta of **−1.15**
means the challenger reduced MAE by 1.15 units on these two forecasts.
Both versions cover the same products here. In your own data, [check
which observations matched](evaluation.md) before drawing conclusions.

## 7. Inspect the forecasts

```python
snapshot = archive.as_of("2026-06-01")
print(len(snapshot))
```

The snapshot contains eight forecast rows (two versions × two products ×
two targets). The cutoff applies to the origin, so future targets appear.
A date alone means midnight. Backfilled or overwritten forecasts for an
earlier origin appear in the current view. See [concepts](concepts.md).

To check the two pairs behind the original one-day score, run

```python
rows = archive.drill(
    {
        "model_id": "prophet",
        "model_version": "2.1",
        "horizon": 1,
        "basis": "latest",
    }
)
print(rows)
```

Compare `value` with `actual_value` for each product. Next, try
[other metrics](evaluation.md), [import your own data](ingestion.md)
or browse the [API reference](api-reference.md).
