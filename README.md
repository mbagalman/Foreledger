# Foreledger

Foreledger is a Python library for measuring forecast accuracy in production.
Save each forecast when you make it, then register the observed values
(actuals) as they arrive. Foreledger stores the history locally in Parquet
and uses DuckDB to query it.

- **How far ahead can we plan?** Measure error by the number of days
  between a forecast and its target.
- **Did the new model improve?** Run versions side by side and compare
  their scores and sample sizes.
- **What changed after a correction?** Keep each revision and choose
  between the latest actuals and the values your team approved.

## Quick start

Requires Python ≥ 3.11. Install the package:

```bash
python -m pip install foreledger
```

Save the following as `first_forecast.py` and run `python first_forecast.py`.
It creates a local archive in `./forecast_ledger` using two days of synthetic
predictions and actuals:

```python
import pandas as pd

from foreledger import ForecastArchive

archive = ForecastArchive("./forecast_ledger")

predictions = pd.DataFrame(
    {
        "series_id": ["store_A", "store_A"],
        "target": pd.to_datetime(["2026-06-02", "2026-06-03"]),
        "value": [105.0, 112.0],
    }
)
archive.ingest(
    predictions,
    model_id="baseline",
    model_version="v1",
    origin="2026-06-01",
)

actuals = predictions.assign(value=[101.0, 106.0])
archive.register_actuals(actuals, source="demo", recorded_at="2026-06-04")

curve = archive.accuracy_curve(metric="MAE", model_id="baseline", model_version="v1")
cols = ["horizon", "value", "n", "n_missing_actuals", "status"]
print(curve.to_frame()[cols].to_string(index=False))
```

Expected output:

```text
 horizon  value  n  n_missing_actuals status
       1    4.0  1                  0     ok
       2    6.0  1                  0     ok
```

Mean absolute error (MAE) was 4 units one day ahead. The two-day forecast
missed by 6. Both have actuals, so their status is `ok`. Missing actuals
are counted explicitly and produce `partial` or `insufficient` results.

## Documentation

- [Quick start](https://github.com/mbagalman/Foreledger/blob/main/docs/quickstart.md) — Compare two model versions and score revised actuals.
- [Concepts](https://github.com/mbagalman/Foreledger/blob/main/docs/concepts.md) — Understand origins, targets, horizons and coverage.
- [Ingestion](https://github.com/mbagalman/Foreledger/blob/main/docs/ingestion.md) — Map your columns, import Nixtla output and retry writes.
- [Evaluation](https://github.com/mbagalman/Foreledger/blob/main/docs/evaluation.md) — Choose metrics, compare samples and inspect individual errors.
- [Archive management](https://github.com/mbagalman/Foreledger/blob/main/docs/archive-management.md) — Reopen, back up and audit an archive.
- [API reference](https://github.com/mbagalman/Foreledger/blob/main/docs/api-reference.md) — Look up signatures, defaults, return values and errors.
- [Troubleshooting](https://github.com/mbagalman/Foreledger/blob/main/docs/troubleshooting.md) — Diagnose missing scores, conflicts and failed writes.

For a larger demo, run `python examples/quickstart.py` from a source
checkout with Foreledger installed. It prints text charts and saves a PNG
if you have installed `matplotlib`.

## License

[MIT](https://github.com/mbagalman/Foreledger/blob/main/LICENSE).
