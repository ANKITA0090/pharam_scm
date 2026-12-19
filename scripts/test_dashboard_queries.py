"""Runs every dashboard dataset query against the SQL warehouse (read-only) and prints row counts plus a
sample for the default medicine. Usage: python scripts/test_dashboard_queries.py <profile> <warehouse_id>"""
import json
import subprocess
import sys

from dashboard_queries import DATASETS, DEFAULT_MEDICINE

profile, warehouse = sys.argv[1], sys.argv[2]


def run(sql):
    body = {"warehouse_id": warehouse, "catalog": "ankita_behera", "schema": "pharma_scm",
            "statement": sql, "wait_timeout": "50s"}
    out = subprocess.run(["databricks", "api", "post", "/api/2.0/sql/statements", "--profile", profile,
                          "--json", json.dumps(body)], capture_output=True, text=True, shell=False)
    r = json.loads(out.stdout or "{}")
    if r.get("status", {}).get("state") != "SUCCEEDED":
        return None, r.get("status", {}).get("error", {}).get("message", out.stderr[:500])
    return r, None


failed = 0
for name, (_, sql) in DATASETS.items():
    q = sql.strip()
    r, err = run(f"SELECT COUNT(*) AS n FROM ({q})")
    if err:
        failed += 1
        print(f"FAIL {name}: {err}")
        continue
    n = r["result"]["data_array"][0][0]
    line = f"ok   {name}: {n} rows"
    if name.startswith("m_"):
        r2, _ = run(f"SELECT * FROM ({q}) WHERE medicine_name = '{DEFAULT_MEDICINE}' LIMIT 3")
        cols = [c["name"] for c in r2["manifest"]["schema"]["columns"]]
        rows = r2["result"].get("data_array", []) if r2 else []
        line += f" | {DEFAULT_MEDICINE}: sample {[dict(zip(cols, x)) for x in rows[:1]]}"
    print(line)
print("FAILED:", failed)
