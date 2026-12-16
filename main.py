"""
Herkules -> GCS creatives sync (Cloud Run Job)

Steps
  1. Pull in-scope media plans from the Herkules Integration API and build
     download_order_initial (one row per main-creative download URL).
  2. download_order_final = download_order_initial minus files already in storage
     (rows in the BigQuery manifest with the same creatives_join_key + download_url).
  3. Cleanup: delete stored files that are no longer in download_order_initial,
     then delete empty "folders" (placeholder objects ending with '/').
  4. Download every row of download_order_final to its gcs_url.
  5. Overwrite the BigQuery manifest with download_order_initial. Every file that
     was downloaded successfully is registered; only failed downloads are left out
     (they are retried next run) and listed in a 'failed downloads summary' log.

All configuration comes from environment variables (see README).
"""

import datetime as dt
import json
import logging
import mimetypes
import os
import random
import re
import sys
import time
import urllib.parse
from email.message import Message

import requests
from google.cloud import bigquery, storage

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
API_URL = os.environ.get("HERKULES_API_URL", "https://hub.herkulesworks.com/api/v1").rstrip("/")
CLIENT_ID = os.environ["HERKULES_CLIENT_ID"]
CLIENT_SECRET = os.environ["HERKULES_CLIENT_SECRET"]

GCS_BUCKET = os.environ.get("GCS_BUCKET", "loreal-agent-creatives")
GCS_PREFIX = os.environ.get("GCS_PREFIX", "creatives").strip("/")
MANIFEST_TABLE = os.environ.get(
    "BQ_MANIFEST_TABLE", "groupm-poland-gds-reports.loreal_analytics.creatives_storage_manifest"
)
BQ_LOCATION = os.environ.get("BQ_LOCATION", "europe-west3")
SHAREPOINT_BASE = os.environ.get(
    "SHAREPOINT_BASE",
    "https://insidemedia.sharepoint.com/sites/L'OrealCreativesStorage/Shared Documents/creatives",
).rstrip("/")

LOOKBACK_DAYS = int(os.environ.get("LOOKBACK_DAYS", "90"))
LOOKAHEAD_DAYS = int(os.environ.get("LOOKAHEAD_DAYS", "3"))
PLAN_STAGES = ["IN_DELIVERY", "COMPLETED", "ARCHIVED"]
DRY_RUN = os.environ.get("DRY_RUN", "false").lower() == "true"  # build + log, no GCS/BQ writes

# Minimum seconds between calls per API budget (defaults in openapi.json:
# list/search 60/min, details 120/min, asset starts 30/min) + safety margin.
MIN_INTERVAL = {"token": 7.0, "list": 1.1, "detail": 0.55, "asset": 2.1}
MAX_RETRIES = 6

logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)


def jlog(message, severity="INFO", **fields):
    """Structured log line -> parsed as jsonPayload by Cloud Logging."""
    print(json.dumps({"severity": severity, "message": message, **fields}, default=str), flush=True)


MANIFEST_COLUMNS = [
    "mediaplan", "mediaplan_code", "placement", "standardized_placement",
    "phase", "standardized_phase", "ad_name", "ad_naming", "download_url",
    "herkules_creative_name", "target_file_name", "gcs_url", "sharepoint_url",
    "creatives_join_key",
]
MANIFEST_SCHEMA = [bigquery.SchemaField(c, "STRING") for c in MANIFEST_COLUMNS] + [
    bigquery.SchemaField("loaded_at", "TIMESTAMP"),
]


# --------------------------------------------------------------------------
# Herkules API client (token refresh + rate limiting + Retry-After)
# --------------------------------------------------------------------------
class HerkulesClient:
    def __init__(self):
        self.session = requests.Session()
        self._token = None
        self._token_expiry = 0.0
        self._last_call = {}

    def _throttle(self, budget):
        wait = MIN_INTERVAL[budget] - (time.monotonic() - self._last_call.get(budget, 0.0))
        if wait > 0:
            time.sleep(wait)
        self._last_call[budget] = time.monotonic()

    @staticmethod
    def _retry_after(resp, attempt):
        try:
            base = float(resp.headers.get("Retry-After", ""))
        except ValueError:
            base = min(60, 2 ** attempt)
        return base + random.uniform(0, 1.5)

    def token(self):
        if self._token and time.time() < self._token_expiry - 60:
            return self._token
        for attempt in range(MAX_RETRIES):
            self._throttle("token")
            r = self.session.post(
                f"{API_URL}/oauth/token",
                auth=(CLIENT_ID, CLIENT_SECRET),
                data={"grant_type": "client_credentials"},
                timeout=30,
            )
            if r.status_code in (429, 503):
                time.sleep(self._retry_after(r, attempt))
                continue
            if r.status_code != 200:
                raise RuntimeError(f"Token request failed: {r.status_code} {r.text[:300]}")
            body = r.json()
            self._token = body["access_token"]
            self._token_expiry = time.time() + float(body.get("expires_in", 900))
            return self._token
        raise RuntimeError("Token request kept being rate limited")

    def request(self, method, path_or_url, budget, stream=False, **kwargs):
        url = path_or_url if path_or_url.startswith("http") else f"{API_URL}{path_or_url}"
        for attempt in range(MAX_RETRIES):
            self._throttle(budget)
            headers = {"Authorization": f"Bearer {self.token()}"}
            try:
                r = self.session.request(method, url, headers=headers, timeout=(30, 300),
                                         stream=stream, **kwargs)
            except requests.RequestException:
                time.sleep(min(60, 2 ** attempt) + random.uniform(0, 1))
                continue
            if r.status_code in (429, 503):
                # Do NOT renew the token because of 429 (API contract).
                time.sleep(self._retry_after(r, attempt))
                continue
            if r.status_code == 401 and attempt == 0:
                self._token = None  # expired/revoked token -> mint a new one once
                continue
            if r.status_code >= 500:
                time.sleep(min(60, 2 ** attempt) + random.uniform(0, 1))
                continue
            return r
        raise RuntimeError(f"{method} {url} failed after {MAX_RETRIES} attempts")

    def list_plans(self, filters):
        """POST /media-plans/search with cursor pagination (same filters on every page)."""
        cursor, items = None, []
        while True:
            body = {"filters": filters, "limit": 100}
            if cursor:
                body["cursor"] = cursor
            r = self.request("POST", "/media-plans/search", "list", json=body)
            if r.status_code != 200:
                raise RuntimeError(f"Plan search failed: {r.status_code} {r.text[:500]}")
            page = r.json()
            items.extend(page["items"])
            cursor = page.get("nextCursor")
            if not cursor:
                return items

    def get_plan(self, plan_id):
        r = self.request("GET", f"/media-plans/{plan_id}", "detail")
        if r.status_code != 200:
            raise RuntimeError(f"Plan {plan_id} failed: {r.status_code} {r.text[:300]}")
        return r.json()


# --------------------------------------------------------------------------
# Naming / standardisation helpers (all strings lowercased - rule E)
# --------------------------------------------------------------------------
INFLUENCER_PLACEHOLDERS = {"na", "none", "noone", "nd", "puste", "x", "video",
                           "videotest", "instream", "empty"}


def norm(s):
    """herkules_creative_naming_rules.md §1.1"""
    if s is None:
        return None
    s = re.sub(r"[\s\u00a0]+", " ", str(s)).strip().lower()
    return None if s in ("", "unknown") else s


def slug(s):
    """Folder-safe lowercase value: whitespace -> '-'."""
    s = norm(s)
    return None if s is None else re.sub(r"\s+", "-", s)


def influencer_key(name):
    """§1.3 - strip non-alphanumerics, map placeholders to NULL."""
    if not name:
        return None
    k = re.sub(r"[^a-z0-9]", "", name.lower())
    return None if (k == "" or k in INFLUENCER_PLACEHOLDERS) else k


def herkules_group(placement_name):
    """§2.1"""
    p = (placement_name or "").strip().upper()
    return p if p in ("META", "TIKTOK", "YOUTUBE", "PINTEREST", "SNAPCHAT") else "OTHER"


def herkules_creative_name(placement_name, ad_name, naming_value):
    """§3 - 'herkules' table rules."""
    grp = herkules_group(placement_name)
    if not ad_name or not ad_name.strip():
        return None
    is_influencer = re.match(r"^publication", ad_name.strip(), re.I) is not None
    if is_influencer and grp in ("META", "TIKTOK", "YOUTUBE"):
        nv = norm(naming_value)
        if nv is None:
            return None  # do not fall back to publication1
        if grp in ("META", "TIKTOK"):
            m = re.match(r"^(.*?)_influencer-creator", nv)
            raw = m.group(1) if m else re.match(r"^([^_]*)", nv).group(1)
        else:  # YOUTUBE: part before first hyphen/underscore
            m = re.match(r"^([^-_]+)", nv)
            raw = m.group(1) if m else None
        return influencer_key(raw)
    return re.sub(r"\s+", "-", ad_name.strip()).lower()


def standardize_phase(phase_name, standardized_placement):
    """
    Rules D, in order. Unmatched -> 'other' (same fallback in dbt).
    META consideration is split by the Herkules phase suffix:
      'Auction consideration (BS)'      -> consideration-bs
      'Auction consideration (Partner)' -> consideration-partner
    Meta consideration without a suffix stays 'consideration'.
    """
    if standardized_placement == "youtube":
        return "awareness-consideration"
    p = (phase_name or "").lower()
    if "conversion" in p or "cve" in p or "cva" in p:
        return "conversion"
    if "consideration" in p:
        if standardized_placement == "meta":
            if re.search(r"\(\s*bs\s*\)", p):
                return "consideration-bs"
            if re.search(r"\(\s*partner\s*\)", p):
                return "consideration-partner"
        return "consideration"
    if "awareness" in p:
        return "awareness"
    return "other"


def mediaplan_code(plan_name):
    """
    Last three underscore-separated parts of the plan name in YYYY-CC-ddd form:
    'CPD_Mixa_Urea_S2CPD_OCT-NOV-2026_PL_505' -> '2026-pl-505'
    (the year is the end of the period segment). Lowercased (rule E).
    Matches custom_rpt_media-plans.herkules_id (2026_PL_505) after
    lowercasing and '_' -> '-'.
    """
    name = (plan_name or "").strip()
    m = re.search(r"(\d{4})_([A-Za-z]{2})_(\d+)\s*$", name)
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}".lower() if m else None


def first_naming(naming_list):
    for v in naming_list or []:
        if v and str(v).strip():
            return str(v)
    return None


def main_asset_url(ad):
    """
    Main version = ad-level assets[] (reformats[] are other aspect ratios).
    Fallback: a reformat whose aspectRatio is literally 'main'.
    Returns (download_url, naming) or (None, None).
    """
    # Naming: ad-level first; YouTube often carries naming only on reformats.
    naming = first_naming(ad.get("naming")) or next(
        (first_naming(rf.get("naming")) for rf in ad.get("reformats") or []
         if first_naming(rf.get("naming"))), None)
    for a in ad.get("assets") or []:
        if a.get("downloadUrl"):
            return a["downloadUrl"], naming
    for rf in ad.get("reformats") or []:
        if str(rf.get("aspectRatio", "")).strip().lower() == "main":
            asset = rf.get("asset") or {}
            urls = [asset.get("downloadUrl")] + [x.get("downloadUrl") for x in rf.get("assets") or []]
            urls = [u for u in urls if u]
            if urls:
                return urls[0], first_naming(rf.get("naming")) or naming
    return None, None


def gcs_object_path(code, placement, phase, file_name):
    return f"{GCS_PREFIX}/{code}/{placement}/{phase}/{file_name}"


def public_gcs_url(object_path):
    return f"https://storage.googleapis.com/{GCS_BUCKET}/{urllib.parse.quote(object_path)}"


def sharepoint_url(code, placement, phase, file_name):
    return f"{SHAREPOINT_BASE}/{code}/{placement}/{phase}/{file_name}"


# --------------------------------------------------------------------------
# Step 1 - download_order_initial
# --------------------------------------------------------------------------
def build_download_order_initial(client):
    today = dt.date.today()
    date_from = today - dt.timedelta(days=LOOKBACK_DAYS)
    date_to = today + dt.timedelta(days=LOOKAHEAD_DAYS)

    # API: activeFrom => planEnd >= activeFrom. Upper bound on endDate is applied below.
    plans = client.list_plans({
        "recordStatus": ["ACTIVE"],
        "stage": PLAN_STAGES,
        "activeFrom": date_from.isoformat(),
    })
    in_scope = [
        p for p in plans
        if p.get("endDate") and date_from <= dt.date.fromisoformat(p["endDate"]) <= date_to
    ]
    jlog("plans selected", plans_returned=len(plans), plans_in_scope=len(in_scope),
         end_date_from=date_from, end_date_to=date_to)

    rows, stats = [], {"ads": 0, "no_asset": 0, "no_name": 0, "no_code": 0}
    for p in in_scope:
        detail = client.get_plan(p["id"])
        plan = detail["mediaPlan"]
        code = mediaplan_code(plan["name"])
        for pl in detail.get("placements", []):
            std_placement = slug(pl.get("name"))
            for ph in pl.get("phases", []):
                std_phase = standardize_phase(ph.get("name"), std_placement)
                for camp in ph.get("campaigns", []):
                    for adset in camp.get("adSets", []):
                        ads = []
                        for ad in adset.get("ads", []):
                            ads.append(ad)
                            ads.extend(ad.get("assignedAddOns") or [])  # e.g. TikTok Display Card
                        for ad in ads:
                            stats["ads"] += 1
                            url, naming = main_asset_url(ad)
                            if not url:
                                stats["no_asset"] += 1
                                continue
                            hname = herkules_creative_name(pl.get("name"), ad.get("name"), naming)
                            if not hname:
                                stats["no_name"] += 1
                                continue
                            if not code:
                                stats["no_code"] += 1
                                continue
                            rows.append({
                                "mediaplan": norm(plan["name"]),
                                "mediaplan_code": code,
                                "placement": norm(pl.get("name")),
                                "standardized_placement": std_placement,
                                "phase": norm(ph.get("name")),
                                "standardized_phase": std_phase,
                                "ad_name": norm(ad.get("name")),
                                "ad_naming": norm(naming),
                                "download_url": url,  # URL kept as-is (case-sensitive)
                                "herkules_creative_name": hname,
                                "target_file_name": None,  # extension known at download time
                                "gcs_url": None,
                                "sharepoint_url": None,
                                "creatives_join_key": "|".join([code, std_placement, std_phase, hname]),
                            })

    # creatives_join_key must be unique (PBI: bridge *:1 manifest).
    # Keep the first occurrence (API order); log the dropped duplicates.
    seen, unique_rows, dupes = set(), [], []
    for r in rows:
        if r["creatives_join_key"] in seen:
            dupes.append(r["creatives_join_key"])
            continue
        seen.add(r["creatives_join_key"])
        unique_rows.append(r)
    jlog("download_order_initial built", rows=len(unique_rows),
         duplicate_keys_dropped=len(dupes), duplicate_key_examples=sorted(set(dupes))[:20], **stats)
    return unique_rows


# --------------------------------------------------------------------------
# Manifest (BigQuery)
# --------------------------------------------------------------------------
def read_manifest(bq):
    try:
        bq.get_table(MANIFEST_TABLE)
    except Exception:
        jlog("manifest table does not exist yet - treating as empty", table=MANIFEST_TABLE)
        return []
    q = f"SELECT {', '.join(MANIFEST_COLUMNS)} FROM `{MANIFEST_TABLE}`"
    return [dict(r) for r in bq.query(q, location=BQ_LOCATION).result()]


def write_manifest(bq, rows):
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    payload = [{**{c: r.get(c) for c in MANIFEST_COLUMNS}, "loaded_at": now} for r in rows]
    job_config = bigquery.LoadJobConfig(
        schema=MANIFEST_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
    )
    bq.load_table_from_json(payload, MANIFEST_TABLE, job_config=job_config,
                            location=BQ_LOCATION).result()
    jlog("manifest overwritten", table=MANIFEST_TABLE, rows=len(payload))


def stored_object_path(row):
    """Object path of a manifest row, derived from its gcs_url."""
    prefix = f"https://storage.googleapis.com/{GCS_BUCKET}/"
    url = row.get("gcs_url") or ""
    return urllib.parse.unquote(url[len(prefix):]) if url.startswith(prefix) else None


# --------------------------------------------------------------------------
# Step 3 - cleanup
# --------------------------------------------------------------------------
def cleanup(bucket, manifest, initial_keys):
    to_delete = [m for m in manifest
                 if (m["creatives_join_key"], m["download_url"]) not in initial_keys]
    deleted = 0
    for m in to_delete:
        path = stored_object_path(m)
        if not path:
            continue
        if DRY_RUN:
            jlog("DRY_RUN would delete", object=path)
            continue
        try:
            bucket.blob(path).delete()
            deleted += 1
        except Exception as e:  # already gone etc.
            jlog("delete failed", severity="WARNING", object=path, error=str(e))

    # GCS has no real folders. Remove placeholder objects ('.../') that no longer
    # have any content below them (created e.g. by the console).
    removed_folders = 0
    if not DRY_RUN:
        all_names = [b.name for b in bucket.list_blobs(prefix=f"{GCS_PREFIX}/")]
        files = [n for n in all_names if not n.endswith("/")]
        for folder in sorted((n for n in all_names if n.endswith("/")), key=len, reverse=True):
            if folder == f"{GCS_PREFIX}/":
                continue
            if not any(f.startswith(folder) for f in files):
                bucket.blob(folder).delete()
                removed_folders += 1
    jlog("cleanup done", files_to_delete=len(to_delete), files_deleted=deleted,
         empty_folders_removed=removed_folders)


# --------------------------------------------------------------------------
# Step 4 - download
# --------------------------------------------------------------------------
def extension_from_response(resp):
    cd = resp.headers.get("Content-Disposition", "")
    if cd:
        msg = Message()
        msg["content-disposition"] = cd
        fname = msg.get_filename()
        if fname:
            ext = os.path.splitext(fname)[1].lower()
            if ext:
                return ext
    ctype = (resp.headers.get("Content-Type") or "").split(";")[0].strip()
    return (mimetypes.guess_extension(ctype) or "").lower() if ctype else ""


def download_one(client, bucket, row):
    resp = client.request("GET", row["download_url"], "asset", stream=True)
    if resp.status_code != 200:
        raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:200]}")
    ext = extension_from_response(resp)
    file_name = f"{row['herkules_creative_name']}{ext}"
    path = gcs_object_path(row["mediaplan_code"], row["standardized_placement"],
                           row["standardized_phase"], file_name)
    blob = bucket.blob(path)
    content_type = resp.headers.get("Content-Type") or "application/octet-stream"
    with blob.open("wb", content_type=content_type) as fh:
        for chunk in resp.iter_content(chunk_size=4 * 1024 * 1024):
            if chunk:
                fh.write(chunk)
    resp.close()
    return file_name, path


# --------------------------------------------------------------------------
# Orchestration
# --------------------------------------------------------------------------
def main():
    started = time.time()
    client = HerkulesClient()
    bq = bigquery.Client()
    bucket = storage.Client().bucket(GCS_BUCKET)

    # 1. initial order
    initial = build_download_order_initial(client)

    # 2. final order = initial minus files already stored
    manifest = read_manifest(bq)
    stored = {(m["creatives_join_key"], m["download_url"]): m for m in manifest}
    final = []
    for r in initial:
        prev = stored.get((r["creatives_join_key"], r["download_url"]))
        if prev and prev.get("gcs_url"):
            # already in storage -> reuse file name / URLs
            r.update({k: prev[k] for k in ("target_file_name", "gcs_url", "sharepoint_url")})
        else:
            final.append(r)
    jlog("download_order_final built", initial_rows=len(initial),
         already_stored=len(initial) - len(final), to_download=len(final))

    # 3. cleanup (before download, so a changed file can be written to the same path)
    initial_keys = {(r["creatives_join_key"], r["download_url"]) for r in initial}
    cleanup(bucket, manifest, initial_keys)

    # 4. download
    if DRY_RUN:
        jlog("DRY_RUN - skipping downloads and manifest write",
             sample=[{k: r[k] for k in ("creatives_join_key", "download_url")} for r in final[:20]])
        return
    failed = {}  # creatives_join_key -> failure details
    for i, r in enumerate(final, 1):
        try:
            file_name, path = download_one(client, bucket, r)
            r["target_file_name"] = file_name
            r["gcs_url"] = public_gcs_url(path)
            r["sharepoint_url"] = sharepoint_url(r["mediaplan_code"], r["standardized_placement"],
                                                 r["standardized_phase"], file_name)
        except Exception as e:
            planned = gcs_object_path(r["mediaplan_code"], r["standardized_placement"],
                                      r["standardized_phase"], r["herkules_creative_name"] + ".<ext>")
            failed[r["creatives_join_key"]] = {
                "creatives_join_key": r["creatives_join_key"],
                "target_file": planned,
                "download_url": r["download_url"],
                "error": str(e)[:500],
            }
            jlog("download failed", severity="WARNING", **failed[r["creatives_join_key"]])
        if i % 50 == 0:
            jlog("download progress", done=i, total=len(final), failed=len(failed))

    # 5. manifest: all successfully stored files are registered; failed ones are retried next run
    manifest_rows = [r for r in initial if r["creatives_join_key"] not in failed and r.get("gcs_url")]
    write_manifest(bq, manifest_rows)
    jlog("run finished", manifest_rows=len(manifest_rows), downloaded=len(final) - len(failed),
         failed=len(failed), seconds=round(time.time() - started))
    if failed:
        # One summary entry listing every key / target file / URL that was not downloaded.
        jlog("failed downloads summary", severity="ERROR",
             failed_count=len(failed), failed_downloads=list(failed.values()))
        sys.exit(1)  # execution marked failed = "not all files were downloaded"


if __name__ == "__main__":
    main()
