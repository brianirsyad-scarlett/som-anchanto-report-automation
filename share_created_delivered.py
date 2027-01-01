"""Daily shared extract: this year's Anchanto ordered quantity per created date, marketplace and item name.

Reads the PRODUCTION parquet gs://bucket_som/sales_parquet/Anchanto.parquet (the file BigQuery and
Power BI use) and writes ONE csv with four columns:

    CreatedOn (date) | Marketplace | Brand | Category | TypeOfItem | OrderStatus | ProductName | ItemName | Quantity (sum of Ordered Quantity)

for orders created from 1 Jan of YEAR, to the SharePoint folder TradeMarketingSAS / Shared Documents / SOM /
Anchanto_Shared as Anchanto_Daily_Quantity_<YEAR>.csv (~280k rows, ~25 MB, opens directly in Excel; no filter applied - users filter brand/type/status themselves), overwritten
every run, plus a small _last_updated.txt. Old files of earlier formats (parquet / period zips) are removed.

Auth: the existing delegated Microsoft Graph token cache of som-sellthrough in
gs://bucket_som/_state/som-sellthrough/msal_token_cache.json (scopes include AllSites.Write).
If that login has expired, sign in again the same way as for som-sellthrough.

Safety: nothing is uploaded if the new extract has fewer than 98% of the rows of the last
published one, or if the source parquet has not changed since the last publish (unless force=true).
"""
import base64
import datetime as dt
import hashlib
import html
import io
import json
import os
import re
import sys
import tempfile
import time
from zoneinfo import ZoneInfo

import msal
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests
from google.cloud import storage

BUCKET = os.environ.get("GCS_BUCKET", "bucket_som")
SRC_BLOB = os.environ.get("SRC_BLOB", "sales_parquet/Anchanto.parquet")
TOKEN_BLOB = "_state/som-sellthrough/msal_token_cache.json"
STATE_BLOB = "_state/anchanto-share/last_publish.json"
# The current year in WIB, one file per year; last year's file stays as last published.
YEAR = int(os.environ.get("YEAR") or dt.datetime.now(ZoneInfo("Asia/Jakarta")).year)
OUT_NAME = f"Anchanto_Daily_Quantity_{YEAR}.csv"
SHARE_URL = os.environ.get(
    "SHARE_URL",
    "https://sasgcoid.sharepoint.com/:f:/r/sites/TradeMarketingSAS/Shared%20Documents/SOM/Anchanto_Shared"
    "?d=wae772ed2655d4d4b8d87bf216a3660d8&csf=1&web=1&e=FkydfL",
)
MIN_RATIO = float(os.environ.get("MIN_RATIO", "0.98"))
FORCE = os.environ.get("FORCE", "false").lower() == "true"
G = "https://graph.microsoft.com/v1.0"
WIB = ZoneInfo("Asia/Jakarta")
OLD_NAME = re.compile(r"^Anchanto_Created_Delivered_.*\.(zip|parquet)$")

bucket = storage.Client().bucket(BUCKET)


def graph_token() -> str:
    blob = bucket.blob(TOKEN_BLOB)
    state = json.loads(blob.download_as_text())
    cache = msal.SerializableTokenCache()
    cache.deserialize(state["cache"])
    raw = json.loads(state["cache"])
    rt = next(iter(raw["RefreshToken"].values()))
    acc = next(iter(raw["Account"].values()))
    app = msal.PublicClientApplication(
        rt["client_id"], authority=f"https://login.microsoftonline.com/{acc['realm']}", token_cache=cache)
    res = app.acquire_token_silent(["Files.Read"], account=app.get_accounts()[0])
    if not res or "access_token" not in res:
        sys.exit("No Graph token - the som-sellthrough Microsoft login has expired; sign in again (see som-sellthrough README).")
    if cache.has_state_changed:   # rotated refresh token must be kept for the other jobs
        state["cache"] = cache.serialize()
        blob.upload_from_string(json.dumps(state))
    return res["access_token"]


def clean_text(col):
    """Names in the master data contain HTML entities and odd spaces (e.g. 'KEY CHAIN MACRAME&NBSP;APDS': the ';'
    broke the row for users whose Excel list separator is ';'). Decode entities, turn every kind of space into one
    plain space, drop control characters, tabs and ';'; keep everything else."""
    cache = {}
    out = []
    for v in col.to_pylist():
        if v not in cache:
            x = v
            if x is not None:
                x = re.sub(r"&nbsp;?", " ", x, flags=re.IGNORECASE)   # html.unescape only knows lower case
                x = html.unescape(x).replace("\xa0", " ").replace(";", " ")
                x = re.sub(r"[\x00-\x1f\x7f]", " ", x)
                x = re.sub(r"\s+", " ", x).strip()
            cache[v] = x
        out.append(cache[v])
    return pa.array(out, pa.string())


MKT_FIX = {"END_NEXUS": "ENDORSE"}   # Power BI labels: no MPL_/WNJ_ prefix, END_NEXUS = ENDORSE
KEYS = ["CreatedOn", "Marketplace", "Brand", "Category", "TypeOfItem", "OrderStatus", "ProductName", "ItemName"]


def build(src: str):
    """-> (source rows, table CreatedOn | Marketplace | Brand | TypeOfItem | OrderStatus | ItemName | Quantity).

    No filter on brand / item type / status: every Online Official filter stays available to the user."""
    t = pq.read_table(src, columns=["CreatedOn", "Marketplace", "Brand", "Category", "Type of Item", "Order Status",
                                    "Product Name", "Item Name", "Ordered Quantity"])
    start = pa.scalar(dt.datetime(YEAR, 1, 1), pa.timestamp("us"))
    end = pa.scalar(dt.datetime(YEAR + 1, 1, 1), pa.timestamp("us"))
    t = t.filter(pc.and_(pc.greater_equal(t["CreatedOn"], start), pc.less(t["CreatedOn"], end)))
    mk = t["Marketplace"]
    for old, new in MKT_FIX.items():
        mk = pc.if_else(pc.equal(mk, old), new, mk)
    mk = pc.replace_substring_regex(mk, r"^(MPL|WNJ)_", "")
    t = pa.table({"CreatedOn": pc.cast(t["CreatedOn"], pa.date32()), "Marketplace": mk, "Brand": t["Brand"], "Category": t["Category"],
                  "TypeOfItem": t["Type of Item"], "OrderStatus": t["Order Status"],
                  "ProductName": clean_text(t["Product Name"]), "ItemName": clean_text(t["Item Name"]),
                  "Quantity": t["Ordered Quantity"]})
    g = t.group_by(KEYS).aggregate([("Quantity", "sum")])
    g = g.rename_columns(["Quantity" if n == "Quantity_sum" else n for n in g.column_names])
    g = g.select(KEYS + ["Quantity"])
    g = g.sort_by([(k, "ascending") for k in KEYS])
    return t.num_rows, g


def to_csv(g, path: str) -> str:
    buf = io.BytesIO()
    pacsv.write_csv(g, buf, write_options=pacsv.WriteOptions(quoting_style="needed"))
    data = buf.getvalue()
    with open(path, "wb") as f:
        f.write(data)
    return hashlib.sha256(data).hexdigest()


def folder(token: str):
    h = {"Authorization": f"Bearer {token}"}
    enc = "u!" + base64.urlsafe_b64encode(SHARE_URL.encode()).decode().rstrip("=")
    r = requests.get(f"{G}/shares/{enc}/driveItem", headers=h, timeout=60)
    r.raise_for_status()
    item = r.json()
    return h, item["parentReference"]["driveId"], item["id"]


def upload(token: str, path: str, name: str):
    h, drive, fid = folder(token)
    size = os.path.getsize(path)
    sess = requests.post(f"{G}/drives/{drive}/items/{fid}:/{name}:/createUploadSession", headers=h,
                         json={"item": {"@microsoft.graph.conflictBehavior": "replace"}}, timeout=60)
    sess.raise_for_status()
    url = sess.json()["uploadUrl"]
    chunk = 320 * 1024 * 40   # 12.5 MiB, a multiple of 320 KiB as Graph requires
    with open(path, "rb") as f:
        pos = 0
        while pos < size:
            data = f.read(chunk)
            for attempt in range(5):
                rr = requests.put(url, data=data, timeout=300, headers={
                    "Content-Length": str(len(data)),
                    "Content-Range": f"bytes {pos}-{pos + len(data) - 1}/{size}"})
                if rr.status_code in (200, 201, 202):
                    break
                time.sleep(5 * (attempt + 1))
            else:
                sys.exit(f"upload of {name} failed at byte {pos}: {rr.status_code} {rr.text[:300]}")
            pos += len(data)
    print(f"uploaded {name}: {rr.json().get('size'):,} bytes", flush=True)


def remove_old(token: str):
    """Delete files of the earlier formats (parquet / period zips) once the new csv is in place."""
    h, drive, fid = folder(token)
    url = f"{G}/drives/{drive}/items/{fid}/children?$top=200&$select=id,name"
    while url:
        j = requests.get(url, headers=h, timeout=60).json()
        for it in j.get("value", []):
            if OLD_NAME.match(it["name"]):
                r = requests.delete(f"{G}/drives/{drive}/items/{it['id']}", headers=h, timeout=60)
                print(f"removed old {it['name']}: {r.status_code}", flush=True)
        url = j.get("@odata.nextLink")


def main():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, "Anchanto.parquet")
    sblob = bucket.blob(SRC_BLOB)
    sblob.reload()
    print(f"source gs://{BUCKET}/{SRC_BLOB} updated {sblob.updated.astimezone(WIB):%Y-%m-%d %H:%M} WIB, "
          f"{sblob.size / 1e6:.0f} MB", flush=True)
    st = bucket.blob(STATE_BLOB)
    last = json.loads(st.download_as_text()) if st.exists() else {}
    is_new_fmt = last.get("format") == "daily-qty-9"
    same_year = last.get("year", 2026) == YEAR   # state written before "year" was stored is 2026
    if is_new_fmt and same_year and last.get("source_updated") == sblob.updated.isoformat() and not FORCE:
        print("source unchanged since the last publish - nothing to do", flush=True)
        return
    if os.environ.get("SRC_LOCAL"):          # local test: use a copy that is already on disk
        src = os.environ["SRC_LOCAL"]
    else:
        sblob.download_to_filename(src)
    rows_in, g = build(src)
    n = g.num_rows
    if not n:
        print(f"no orders created in {YEAR} yet - nothing to publish", flush=True)
        return
    total = pc.sum(g["Quantity"]).as_py()
    print(f"source lines {YEAR}: {rows_in:,} -> {n:,} rows, quantity {total:,}; "
          f"CreatedOn {pc.min(g['CreatedOn'])} .. {pc.max(g['CreatedOn'])}", flush=True)
    if is_new_fmt and same_year and last.get("rows") and n < MIN_RATIO * last["rows"] and not FORCE:
        sys.exit(f"Not published: {n:,} rows is below {MIN_RATIO:.0%} of the last publish ({last['rows']:,}). "
                 "Re-run with force=true if the drop is real.")

    path = os.path.join(tmp, OUT_NAME)
    sha = to_csv(g, path)
    token = graph_token()
    now = dt.datetime.now(WIB)
    if not (is_new_fmt and last.get("sha") == sha and not FORCE):
        upload(token, path, OUT_NAME)
    else:
        print("csv content unchanged - not re-uploaded", flush=True)
    note = os.path.join(tmp, "_last_updated.txt")
    with open(note, "w", encoding="utf-8") as f:
        f.write(f"{OUT_NAME}\n"
                f"Updated     : {now:%Y-%m-%d %H:%M} WIB\n"
                f"Source      : Anchanto (production parquet, updated {sblob.updated.astimezone(WIB):%Y-%m-%d %H:%M} WIB)\n"
                f"Scope       : orders created from {YEAR}-01-01 to {pc.max(g['CreatedOn'])}\n"
                f"Columns     : CreatedOn (date) | Marketplace | Brand | Category | TypeOfItem | OrderStatus | ProductName | ItemName | Quantity\n"
                f"Quantity    : sum of Ordered Quantity per row; NOTHING is filtered out ({total:,} units in {n:,} rows).\n"
                f"Online Official (Power BI) = Brand SCARLETT + TypeOfItem REGULER/ACTIVITY + OrderStatus not CANCELLED*\n"
                f"              + Marketplace not ENDORSE. Tick those filters in Excel to get the same number.\n")
    upload(token, note, "_last_updated.txt")
    remove_old(token)
    st.upload_from_string(json.dumps({"rows": n, "quantity": total, "at": now.isoformat(), "format": "daily-qty-9", "year": YEAR,
                                      "source_updated": sblob.updated.isoformat(), "sha": sha}))


if __name__ == "__main__":
    main()
