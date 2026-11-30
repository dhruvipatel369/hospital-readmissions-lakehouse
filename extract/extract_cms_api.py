"""Download a CMS Provider Data Catalog dataset as newline-delimited JSON.
Usage: python extract/extract_cms_api.py --dataset hrrp --release 2026-01
"""
import argparse, json, os
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DATASETS = {
    "hrrp": "9n3s-kdb3",           # Hospital Readmissions Reduction Program
    "hospital_info": "xubh-q36u",  # Hospital General Information
}
URL = "https://data.cms.gov/provider-data/api/1/datastore/query/{id}/0"
PAGE = 1000

def make_session():
    s = requests.Session()
    retry = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    s.mount("https://", HTTPAdapter(max_retries=retry))
    return s

def fetch_all(session, dataset_id):
    rows, offset, total = [], 0, None
    while True:
        resp = session.get(URL.format(id=dataset_id),
                           params={"limit": PAGE, "offset": offset, "count": "true"},
                           timeout=60)
        resp.raise_for_status()
        body = resp.json()
        batch = body.get("results", [])
        total = int(body.get("count", 0))
        rows.extend(batch)
        offset += len(batch)
        print(f"  fetched {offset}/{total}")
        if not batch or offset >= total:
            return rows, total

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--dataset", choices=DATASETS, required=True)
    p.add_argument("--release", required=True, help="e.g. 2026-01")
    args = p.parse_args()

    rows, total = fetch_all(make_session(), DATASETS[args.dataset])
    if len(rows) != total:
        raise SystemExit(f"Row count mismatch: got {len(rows)}, API says {total}")

    out_dir = f"output/{args.dataset}/release={args.release}"
    os.makedirs(out_dir, exist_ok=True)
    with open(f"{out_dir}/{args.dataset}.json", "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")   # one record per line
    print(f"Wrote {len(rows)} rows. First record keys: {list(rows[0].keys())}")