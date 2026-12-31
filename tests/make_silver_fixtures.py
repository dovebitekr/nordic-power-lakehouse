"""Build tiny synthetic Silver Parquet so the 3 Silver tests run in CI.

Run: python tests/make_silver_fixtures.py
Writes data/silver/entsoe/{unit_generation,fuel_generation}/part-0000.parquet

The fixture uses one active B14 (Nuclear) unit, with A73 unit sums exactly
equal to the A75 national B14 values, so the physical-consistency test has
something real to check. It is synthetic data for CI only, not real
generation data. Never run this where real Silver Parquet already exists:
the guard below refuses to overwrite it.
"""
from pathlib import Path

import pandas as pd

BASE = Path(__file__).resolve().parent.parent
RES = BASE / "resources"

# Guard: refuse to run where real Silver data already lives.
for p in [
    BASE / "data" / "silver" / "entsoe" / "unit_generation",
    BASE / "data" / "silver" / "entsoe" / "fuel_generation",
]:
    assert not any(p.rglob("*.parquet")), f"Real Silver data already in {p}, refusing to overwrite"

times = pd.date_range("2025-01-15 00:00", periods=4, freq="15min", tz="UTC")
units = pd.read_csv(RES / "fi_power_units_master.csv")
b14 = units[(units["entsoe_psr_code"] == "B14") & (units["is_active"] == True)]
assert len(b14) >= 1, "No active B14 unit in fi_power_units_master.csv"
mrid = b14.iloc[0]["unit_mrid"]

unit_df = pd.DataFrame(
    {
        "start_time_utc": times,
        "unit_mrid": [mrid] * 4,
        "entsoe_psr_code": ["B14"] * 4,
        "generation_mw": [1000.0, 1000.0, 990.0, 1000.0],
    }
)
fuel_df = pd.DataFrame(
    {
        "start_time_utc": times,
        "entsoe_psr_code": ["B14"] * 4,
        "generation_mw": [1000.0, 1000.0, 990.0, 1000.0],
    }
)

for name, df in [("unit_generation", unit_df), ("fuel_generation", fuel_df)]:
    out = BASE / "data" / "silver" / "entsoe" / name
    out.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out / "part-0000.parquet", index=False)
    print(f"wrote {out / 'part-0000.parquet'} ({len(df)} rows)")
