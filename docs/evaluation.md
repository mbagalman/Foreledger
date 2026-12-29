# Evaluate forecasts

[User guide](README.md) · [Concepts](concepts.md) · [API reference](api-reference.md)

The examples continue the [quick start](quickstart.md) in the same session.

## Choose a metric

All four built-ins measure error. Smaller values are better.

| Metric | Interpretation | When to use it |
|---|---|---|
| `MAE` | Mean absolute error in the original units | A typical miss in units sold |
| `RMSE` | Square root of the mean squared error | Large misses matter more |
| `MAPE` | Mean absolute relative error, returned as a fraction (0.12 means 12%) | Compare relative misses when actuals are nonzero |
| `MASE` | MAE divided by mean absolute change between successive matched actuals | Compare error with variation in the scored data |

MAPE drops zero actuals from the calculation. MASE computes differences
in target order within each series, model and version using the matched
sample. It needs at least one such difference and a nonzero scale. A single
observation per series, as in each quick-start horizon, cannot supply it.

## Check coverage before using a score

```python
scope = dict(model_id="prophet", model_version="2.1", period=("2026-06-01", "2026-06-01"))
point = archive.accuracy_at_horizon(1, basis="official", **scope)
print(point.status, point.n, point.n_missing_actuals)
```

The inclusive `period` filters origins. Both endpoints above are midnight.
To restrict products, pass `series="A-100"` or a list of identifiers.

| Status | Meaning |
|---|---|
| `ok` | A value exists and all forecasts have usable actuals. |
| `partial` | A value exists for matched pairs, with some actuals missing or ambiguous. |
| `insufficient` | No value is available. Check for an empty scope, absent actuals or an undefined metric. |

Here one of two forecasts has an official observation. Adding
`fallback="latest"` fills the other and increments `n_fallback`.
`n` counts matched pairs, including zeros excluded by MAPE.
`point.ok` accepts partial results. Require `point.status == "ok"`
for full coverage and check `point.n_fallback == 0` for strict approval
when using the official basis.

## Compare the same observations

```python
versions = [("prophet", "2.1"), ("prophet", "2.2")]
print(archive.compare_curve(versions, horizons=[1, 2], champion=("prophet", "2.1")))
```

The champion is the reference version for its model. A delta is the row’s
score minus that model’s champion score. A negative MAE delta favors the
challenger. The per-query override leaves saved champions unchanged.

Each version is scored independently under the requested filters. Even
equal counts can hide different products or dates. Check the matched keys
before attributing a difference to model quality.

```python
def matched_keys(model, version):
    pairs = archive.drill({"model_id": model, "model_version": version, "horizon": 1})
    return set(pairs[["series_id", "origin", "target"]].itertuples(index=False, name=None))


left, right = [matched_keys(*pair) for pair in versions]
print("Only in 2.1", left - right)
print("Only in 2.2", right - left)
```

For these forecasts both differences are empty. If they differ, narrow
the filters or join the two sets of pairs on the three keys and calculate
errors on their intersection. Carry the same basis, fallback and date
filters into each drill. See [drill](api-reference.md#drill) for key names.

## Add a custom metric

```python
import numpy as np


def bias(forecast, actual):
    return float(np.mean(forecast - actual))


archive.register_metric("bias", bias, summarizable=False)
print(archive.accuracy_at_horizon(1, metric="bias", **scope).value)
```

Positive bias means overprediction. The function receives aligned NumPy
arrays ordered by series and target, then model and version for ties.
Return a finite scalar and use a deterministic function so scores can be
reproduced. The default `summarizable=True` precomputes scores.
Register custom functions on each new archive handle.

Only register trusted code. It runs in your process. Exceptions yield
`insufficient` for the affected score. A timeout also disables the metric
for the session. The timeout limits waiting and cannot stop arbitrary code.
