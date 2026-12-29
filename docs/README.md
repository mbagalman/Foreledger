# Foreledger user guide

[Run your first forecast](../README.md#quick-start) with Python 3.11 or
later, then [compare two model versions](quickstart.md) using the same
sales data.

## Work with your own data

| I want to… | Start here |
|---|---|
| Understand what counts as a run and how dates affect scores | [Concepts](concepts.md) |
| Import forecasts, handle revisions or use Nixtla | [Ingestion](ingestion.md) |
| Pick a metric, check coverage or compare versions | [Evaluation](evaluation.md) |
| Back up, reopen or audit an archive | [Archive management](archive-management.md) |
| Look up a method, argument or return value | [Python API reference](api-reference.md) |
| Investigate a missing score or retry a write | [Troubleshooting](troubleshooting.md) |

## Before you interpret a result

- Horizons are measured in whole **days**. A two-week forecast has horizon 14.
- Check [coverage](evaluation.md#check-coverage-before-using-a-score)
  before comparing scores. The same filters can match different samples.
- [Origin cutoffs](concepts.md#which-time-matters) select current forecasts
  by issue time. Backfilled runs and corrections remain visible.
