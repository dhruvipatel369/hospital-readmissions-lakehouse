"""Copy the state_region reference table from local PostgreSQL to a Parquet file.
Usage: python extract/extract_postgres.py   (needs PG_PASSWORD set first)
"""
import os
from datetime import date
import pandas as pd
from sqlalchemy import create_engine

pw = os.environ.get("PG_PASSWORD")
if not pw:
    raise SystemExit("Set the password first:  set PG_PASSWORD=your_hrrp_password")

engine = create_engine(f"postgresql+psycopg2://hrrp:{pw}@localhost:5432/ops_ref")
df = pd.read_sql("SELECT * FROM state_region", engine)

out_dir = f"output/ref_postgres/extract_date={date.today()}"
os.makedirs(out_dir, exist_ok=True)
df.to_parquet(f"{out_dir}/state_region.parquet", index=False)
print(f"Wrote {len(df)} rows to {out_dir}")