"""Convert each year's HRRP Supplemental workbook into a simple CSV.
Finds the 'FR FY ####' sheet, the header row and the two columns automatically.
Usage: python extract/convert_penalty_file.py
"""
import glob, os, re
import pandas as pd

def norm(text):
    """'Payment\nadjustment  factor' -> 'payment adjustment factor'"""
    return re.sub(r"\s+", " ", str(text)).strip().lower()

for folder in sorted(glob.glob("raw_penalty/fy=*")):
    fy = folder.split("fy=")[1]
    workbooks = [f for f in glob.glob(f"{folder}/*.xlsx") if not os.path.basename(f).startswith("~$")]
    if len(workbooks) != 1:
        raise SystemExit(f"FY {fy}: expected 1 workbook, found {len(workbooks)}")

    # 1
    sheets = pd.ExcelFile(workbooks[0]).sheet_names
    sheet = next(s for s in sheets if norm(s).startswith("fr fy") and "case" not in norm(s))

    # 2. Header row: the first row containing 'Hospital CCN'
    raw = pd.read_excel(workbooks[0], sheet_name=sheet, header=None, dtype=str)
    header_row = next(i for i, row in raw.iterrows()
                      if any(norm(v) == "hospital ccn" for v in row if pd.notna(v)))
    data = raw.iloc[header_row + 1:].copy()
    data.columns = [norm(c) for c in raw.iloc[header_row]]

    # 3. Columns: CCN and payment adjustment factor
    ccn_col = next(c for c in data.columns if "ccn" in c)
    factor_col = next(c for c in data.columns if "payment adjustment factor" in c)

    out = pd.DataFrame({
        "facility_id": data[ccn_col].str.strip(),
        "payment_adjustment_factor": data[factor_col].str.strip().replace(".", ""),
        "program_fy": fy,
    }).dropna(subset=["facility_id"])

    os.makedirs(f"output/penalty_file/fy={fy}", exist_ok=True)
    out.to_csv(f"output/penalty_file/fy={fy}/penalty.csv", index=False)

    factors = pd.to_numeric(out["payment_adjustment_factor"], errors="coerce")
    print(f"FY {fy}: sheet='{sheet}', header row={header_row + 1}, "
          f"rows={len(out)}, factor min={factors.min():.4f}, max={factors.max():.4f}, "
          f"penalized={int((factors < 1).sum())}")