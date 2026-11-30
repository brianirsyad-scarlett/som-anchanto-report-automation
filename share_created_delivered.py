"""Daily shared extract: Anchanto 2026 order lines with created and delivered dates, zipped CSV per 10-day period.

Reads the PRODUCTION parquet gs://bucket_som/sales_parquet/Anchanto.parquet (the file BigQuery and
Power BI use) and writes five columns, one row per Order Number + Item Name + Order Status:

    Order Number | Item Name | Order Status | CreatedOn (earliest) | DeliveredOn (latest, blank = not delivered)

split into one zipped CSV per 10-day period of CreatedOn (1-10, 11-20, 21-end of month; about 0.5-0.8M rows
each, so every file opens in Excel), in the SharePoint folder TradeMarketingSAS / Shared Documents / SOM /
Anchanto_Shared. File names stay the same every day (Anchanto_Created_Delivered_<start>_<end>.zip); only the
periods whose content changed are uploaded. A small _last_updated.txt is rewritten each run.

Auth: the existing delegated Microsoft Graph token cache of som-sellthrough in
gs://bucket_som/_state/som-sellthrough/msal_token_cache.json (scopes include AllSites.Write).
If that login has expired, sign in again the same way as for som-sellthrough.

Safety: nothing is uploaded if the new extract has fewer than 98% of the rows of the last
published one (a half-built source would otherwise replace good files).
"""
import base64
import calendar
import datetime as dt
import hashlib
import io
import json
import os
import sys
import tempfile
import time
import zipfile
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
YEAR = int(os.environ.get("YEAR", "2026"))
SHARE_URL = os.environ.get(
    "SHARE_URL",
    "https://sasgcoid.sharepoint.com/:f:/r/sites/TradeMarketingSAS/Shared%20Documents/SOM/Anchanto_Shared"
    "?d=wae772ed2655d4d4b8d87bf216a3660d8&csf=1&web=1&e=FkydfL",
)
MIN_RATIO = float(os.environ.get("MIN_RATIO", "0.98"))
FORCE = os.environ.get("FORCE", "false").lower() == "true"
G = "https://graph.microsoft.com/v1.0"
WIB = ZoneInfo("Asia/Jakarta")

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


def build(src: str):
    """-> (source rows, extract table): one row per Order Number + Item Name + Order Status."""
    t = pq.read_table(src, columns=["Order Number", "Item Name", "Order Status", "CreatedOn", "Delivery Date"])
    start = pa.scalar(dt.datetime(YEAR, 1, 1), pa.timestamp("us"))
    end = pa.scalar(dt.datetime(YEAR + 1, 1, 1), pa.timestamp("us"))
    t = t.filter(pc.and_(pc.greater_equal(t["CreatedOn"], start), pc.less(t["CreatedOn"], end)))
    g = t.group_by(["Order Number", "Item Name", "Order Status"]).aggregate(
        [("CreatedOn", "min"), ("Delivery Date", "max")])
    ren = {"CreatedOn_min": "CreatedOn", "Delivery Date_max": "DeliveredOn"}
    g = g.rename_columns([ren.get(n, n) for n in g.column_names])
    g = g.select(["Order Number", "Item Name", "Order Status", "CreatedOn", "DeliveredOn"])
    g = g.sort_by([("CreatedOn", "ascending"), ("Order Number", "ascending")])
    return t.num_rows, g


def periods():
    """10-day periods of the year: 1-10, 11-20, 21-end of each month."""
    out = []
    for m in range(1, 13):
        last = calendar.monthrange(YEAR, m)[1]
        for a, b in ((1, 10), (11, 20), (21, last)):
            out.append((dt.date(YEAR, m, a), dt.date(YEAR, m, b)))
    return out


def period_zip(g, a: dt.date, b: dt.date, path: str):
    """Write one period as <name>.zip holding <name>.csv (Excel-friendly dates). -> (rows, sha256 of the csv)."""
    lo = pa.scalar(dt.datetime(a.year, a.month, a.day), pa.timestamp("us"))
    hi = pa.scalar(dt.datetime(b.year, b.month, b.day) + dt.timedelta(days=1), pa.timestamp("us"))
    s = g.filter(pc.and_(pc.greater_equal(g["CreatedOn"], lo), pc.less(g["CreatedOn"], hi)))
    if s.num_rows == 0:
        return 0, None

    def fmt(c):
        return pc.strftime(c.cast(pa.timestamp("s")), format="%Y-%m-%d %H:%M:%S")

    s = pa.table({"Order Number": s["Order Number"], "Item Name": s["Item Name"], "Order Status": s["Order Status"],
                  "CreatedOn": fmt(s["CreatedOn"]), "DeliveredOn": fmt(s["DeliveredOn"])})
    buf = io.BytesIO()
    pacsv.write_csv(s, buf, write_options=pacsv.WriteOptions(quoting_style="needed"))
    data = buf.getvalue()
    inner = os.path.splitext(os.path.basename(path))[0] + ".csv"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as z:
        z.writestr(inner, data)
    return s.num_rows, hashlib.sha256(data).hexdigest()


def upload(token: str, path: str, name: str):
    h = {"Authorization": f"Bearer {token}"}
    enc = "u!" + base64.urlsafe_b64encode(SHARE_URL.encode()).decode().rstrip("=")
    r = requests.get(f"{G}/shares/{enc}/driveItem", headers=h, timeout=60)
    r.raise_for_status()
    item = r.json()
    drive, folder = item["parentReference"]["driveId"], item["id"]
    size = os.path.getsize(path)
    sess = requests.post(f"{G}/drives/{drive}/items/{folder}:/{name}:/createUploadSession", headers=h,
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
    out = rr.json()
    print(f"uploaded {name}: {out.get('size'):,} bytes", flush=True)


def main():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, "Anchanto.parquet")
    sblob = bucket.blob(SRC_BLOB)
    sblob.reload()
    print(f"source gs://{BUCKET}/{SRC_BLOB} updated {sblob.updated.astimezone(WIB):%Y-%m-%d %H:%M} WIB, "
          f"{sblob.size / 1e6:.0f} MB", flush=True)
    st = bucket.blob(STATE_BLOB)
    last = json.loads(st.download_as_text()) if st.exists() else {}
    is_new_fmt = last.get("format") == "zip-periods"
    if is_new_fmt and last.get("source_updated") == sblob.updated.isoformat() and not FORCE:
        print("source unchanged since the last publish - nothing to do", flush=True)
        return
    if os.environ.get("SRC_LOCAL"):          # local test: use a copy that is already on disk
        src = os.environ["SRC_LOCAL"]
    else:
        sblob.download_to_filename(src)
    rows_in, g = build(src)
    n = g.num_rows
    delivered = n - g["DeliveredOn"].null_count
    print(f"source rows {YEAR}: {rows_in:,} -> extract rows {n:,} (delivered {delivered:,}); "
          f"CreatedOn {pc.min(g['CreatedOn'])} .. {pc.max(g['CreatedOn'])}", flush=True)
    if last.get("rows") and n < MIN_RATIO * last["rows"] and not FORCE:
        sys.exit(f"Not published: {n:,} rows is below {MIN_RATIO:.0%} of the last publish ({last['rows']:,}). "
                 "Re-run with force=true if the drop is real.")

    token = graph_token()
    hashes = dict(last.get("hashes", {})) if is_new_fmt else {}
    changed = 0
    for a, b in periods():
        name = f"Anchanto_Created_Delivered_{a:%Y%m%d}_{b:%Y%m%d}.zip"
        path = os.path.join(tmp, name)
        rows, h = period_zip(g, a, b, path)
        if h is None:
            continue
        if hashes.get(name, {}).get("sha") == h and not FORCE:
            os.remove(path)
            continue
        print(f"{name}: {rows:,} rows, {os.path.getsize(path) / 1e6:.1f} MB", flush=True)
        upload(token, path, name)
        hashes[name] = {"sha": h, "rows": rows}
        os.remove(path)
        changed += 1
    print(f"{changed} period file(s) uploaded, {len(hashes) - changed} unchanged", flush=True)

    now = dt.datetime.now(WIB)
    note = os.path.join(tmp, "_last_updated.txt")
    with open(note, "w", encoding="utf-8") as f:
        f.write(f"Anchanto_Created_Delivered_<start>_<end>.zip - one zipped CSV per 10-day period of order creation\n"
                f"Updated     : {now:%Y-%m-%d %H:%M} WIB\n"
                f"Source      : Anchanto (production parquet, updated {sblob.updated.astimezone(WIB):%Y-%m-%d %H:%M} WIB)\n"
                f"Scope       : orders created in {YEAR}\n"
                f"Rows        : {n:,} (one per Order Number + Item Name + Order Status)\n"
                f"Delivered   : {delivered:,} rows have DeliveredOn; blank = not delivered yet\n"
                f"CreatedOn   : earliest order creation time of the line\n"
                f"DeliveredOn : latest 'Delivered On' time of the line\n"
                f"Excel       : unzip, then Data > From Text/CSV (keeps the 18-digit Order Number exact);\n"
                f"              double-clicking the csv turns Order Number into 5.86E+17.\n")
    upload(token, note, "_last_updated.txt")
    st.upload_from_string(json.dumps({"rows": n, "delivered": delivered, "at": now.isoformat(), "format": "zip-periods",
                                      "source_updated": sblob.updated.isoformat(), "hashes": hashes}))


if __name__ == "__main__":
    main()
