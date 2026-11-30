"""Daily shared extract: Anchanto 2026 order lines with created and delivered dates.

Reads the PRODUCTION parquet gs://bucket_som/sales_parquet/Anchanto.parquet (the file BigQuery and
Power BI use) and writes one parquet with five columns, one row per Order Number + Item Name + Order Status:

    Order Number | Item Name | Order Status | CreatedOn (earliest) | DeliveredOn (latest, blank = not delivered)

to the SharePoint folder TradeMarketingSAS / Shared Documents / SOM / Anchanto_Shared, overwriting the
same file name every day so colleagues' Power BI / Power Query links keep working, plus a small
_last_updated.txt.

Auth: the existing delegated Microsoft Graph token cache of som-sellthrough in
gs://bucket_som/_state/som-sellthrough/msal_token_cache.json (scopes include AllSites.Write).
If that login has expired, sign in again the same way as for som-sellthrough.

Safety: nothing is uploaded if the new extract has fewer than 98% of the rows of the last
published one (a half-built source would otherwise replace a good file).
"""
import datetime as dt
import json
import os
import sys
import tempfile
import time
import base64
from zoneinfo import ZoneInfo

import msal
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests
from google.cloud import storage

BUCKET = os.environ.get("GCS_BUCKET", "bucket_som")
SRC_BLOB = os.environ.get("SRC_BLOB", "sales_parquet/Anchanto.parquet")
TOKEN_BLOB = "_state/som-sellthrough/msal_token_cache.json"
STATE_BLOB = "_state/anchanto-share/last_publish.json"
YEAR = int(os.environ.get("YEAR", "2026"))
OUT_NAME = os.environ.get("OUT_NAME", f"Anchanto_Created_Delivered_{YEAR}.parquet")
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


def build(src: str, dst: str):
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
    pq.write_table(g, dst, compression="zstd", compression_level=9, row_group_size=1_000_000)
    return t.num_rows, g


def upload(token: str, path: str, name: str, content_type: str):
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
    print(f"uploaded {name}: {out.get('size'):,} bytes -> {out.get('webUrl')}", flush=True)


def main():
    tmp = tempfile.mkdtemp()
    src = os.path.join(tmp, "Anchanto.parquet")
    sblob = bucket.blob(SRC_BLOB)
    sblob.reload()
    print(f"source gs://{BUCKET}/{SRC_BLOB} updated {sblob.updated.astimezone(WIB):%Y-%m-%d %H:%M} WIB, "
          f"{sblob.size / 1e6:.0f} MB", flush=True)
    st = bucket.blob(STATE_BLOB)
    last = json.loads(st.download_as_text()) if st.exists() else {}
    if last.get("source_updated") == sblob.updated.isoformat() and not FORCE:
        print("source unchanged since the last publish - nothing to do", flush=True)
        return
    if os.environ.get("SRC_LOCAL"):          # local test: use a copy that is already on disk
        src = os.environ["SRC_LOCAL"]
    else:
        sblob.download_to_filename(src)
    dst = os.path.join(tmp, OUT_NAME)
    rows_in, g = build(src, dst)
    n = g.num_rows
    delivered = n - g["DeliveredOn"].null_count
    print(f"source rows {YEAR}: {rows_in:,} -> extract rows {n:,} (delivered {delivered:,}); "
          f"CreatedOn {pc.min(g['CreatedOn'])} .. {pc.max(g['CreatedOn'])}; file {os.path.getsize(dst) / 1e6:.0f} MB",
          flush=True)

    if last.get("rows") and n < MIN_RATIO * last["rows"] and not FORCE:
        sys.exit(f"Not published: {n:,} rows is below {MIN_RATIO:.0%} of the last publish ({last['rows']:,}). "
                 "Re-run with force=true if the drop is real.")

    now = dt.datetime.now(WIB)
    note = os.path.join(tmp, "_last_updated.txt")
    with open(note, "w", encoding="utf-8") as f:
        f.write(f"{OUT_NAME}\n"
                f"Updated     : {now:%Y-%m-%d %H:%M} WIB\n"
                f"Source      : Anchanto (production parquet, updated {sblob.updated.astimezone(WIB):%Y-%m-%d %H:%M} WIB)\n"
                f"Scope       : orders created in {YEAR}\n"
                f"Rows        : {n:,} (one per Order Number + Item Name + Order Status)\n"
                f"Delivered   : {delivered:,} rows have DeliveredOn; blank = not delivered yet\n"
                f"CreatedOn   : earliest order creation time of the line\n"
                f"DeliveredOn : latest 'Delivered On' time of the line\n")
    token = graph_token()
    upload(token, dst, OUT_NAME, "application/octet-stream")
    upload(token, note, "_last_updated.txt", "text/plain")
    st.upload_from_string(json.dumps({"rows": n, "delivered": delivered, "at": now.isoformat(),
                                      "source_updated": sblob.updated.isoformat()}))


if __name__ == "__main__":
    main()
