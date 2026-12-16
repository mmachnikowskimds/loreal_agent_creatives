## Herkules → GCS creatives sync (Cloud Run Job)

The job copies the **main version** of every in-scope Herkules creative to a public GCS bucket. It also keeps an up-to-date manifest in BigQuery. The dbt model custom_dim_creatives_bridge links the reporting fact to this manifest through creatives_join_key.

### Design and main assumptions

#### Architecture

```
Herkules Integration API
        │  (OAuth client credentials, rate-limited)
        ▼
Cloud Run Job  herkules-creatives-sync   ◄── Cloud Scheduler (daily, 21:00 Europe/Warsaw)
        │
        ├──► GCS  gs://loreal-agent-creatives/creatives/{mediaplan_code}/{placement}/{phase}/{file}
        │         (public read – files are opened from reports by URL)
        │
        └──► BigQuery  loreal_analytics.creatives_storage_manifest
                  (one row per stored creative, keyed by creatives_join_key)
                          ▲
dbt  custom_dim_creatives_mapping   (entity_hierarchy_id → creatives_join_key, herkules_creative_label)
                          ▲
Power BI:  custom_fct_multi_platform_ads *:1 custom_dim_creatives_mapping *:1 creatives_storage_manifest
```

#### Design principles
- **Stateless job, state in the manifest.** The container keeps nothing between runs. The BigQuery manifest is the only record of what is stored, and it is used to decide what to download, what to keep and what to delete.
- **Incremental and idempotent.** A file is downloaded only when its (creatives_join_key, download_url) pair is not in the manifest yet. Re-running the job with no changes in Herkules downloads nothing and leaves storage unchanged.
- **Storage mirrors the current scope.** The manifest is overwritten on every run with the in-scope creatives, and files that fell out of scope are deleted. GCS and the manifest therefore always describe the same set of files.
- **Partial failure is not total failure.** Each file is handled separately. Successful downloads are stored and registered; failed ones are left out of the manifest so the next run retries them, and are listed (key, target file, URL, error) in one `failed downloads summary` log entry. The execution is then marked failed to signal that not all files were downloaded.
- **Respect the API limits.** Downloads run one at a time below the API budget, with Retry-After handling and automatic token refresh. Speed is traded for reliability; only the first run is long.
- **One join key, built the same way on both sides.** The job and dbt build creatives_join_key from the same four parts with the same lowercase normalisation, so the fact can be joined to stored files without a lookup table.
- **Configuration outside the code.** All settings are environment variables; the client secret lives in Secret Manager. DRY_RUN=true builds and logs the download orders without writing to GCS or BigQuery.

#### Join key
`creatives_join_key = mediaplan_code | standardized_placement | standardized_phase | herkules_creative_name` (all lowercase), e.g. `2026-pl-300|meta|consideration-bs|ppla1`.

| Part | Job (Herkules side) | dbt (fact side) |
|---|---|---|
| mediaplan_code | `YYYY_CC_N` at the end of the plan name → `yyyy-cc-n` | custom_rpt_media-plans.herkules_id, lowercased, `_` → `-` |
| standardized_placement | Herkules placement name | platform (+ creative-name prefix for CM360/DV360/Google Ads) |
| standardized_phase | Herkules phase name | entity hierarchy touchpoint_funnel (+ campaign name for the Meta split) |
| herkules_creative_name | Herkules ad name (influencers: handle from the naming value) | creative name mapped to Herkules vocabulary (herkules_creative_naming_rules.md) |

#### Main assumptions
- **Media plan identity.** Every Herkules plan name ends with `YYYY_CC_N`, and the same code is stored as herkules_id in custom_rpt_media-plans. Plans without it are skipped (logged as `no_code`).
- **Main version.** The ad-level asset is the main creative; reformats are other aspect ratios of the same creative and are not stored.
- **Herkules is the naming source of truth.** Platform creative names are mapped to Herkules ad-name vocabulary (in-feed1, standard-pin2, bumper1 …), not the other way round. Rows that cannot be mapped get a NULL key; a low match rate for OTHER placements (BLIX, WP, Gazetkowo, CM360 display) is accepted.
- **Meta consideration split.** Herkules books Meta consideration as two phases, "consideration (BS)" and "consideration (Partner)", stored as consideration-bs and consideration-partner. On the fact side the split is inferred from the campaign name: `con-retailer` or `linkcli` → partner, `con` or `lpviews` → bs. This mapping was derived from sample data, not from the naming guides.
- **Fact phase comes from the entity hierarchy.** dbt relies on touchpoint_funnel in custom_dim__benchmark_entity_hierarchy. A creative classified in the wrong funnel there will not join.
- **One file per key.** creatives_join_key must be unique for the Power BI *:1 relationship. When several Herkules ads produce the same key, the first one is kept and the others are logged as duplicates. It is assumed that these are the same creative reused across ad sets; this has not been fully verified.
- **One key per fact entity.** If one entity_hierarchy_id resolves to more than one key (e.g. several media plans), dbt sets the key to NULL rather than guess.
- **File changes are visible as a new asset URL.** A creative is re-downloaded only when its download URL changes. A file replaced under the same asset ID is not refreshed (see Known limitations).
- **Scope window.** Only plans ending between today − 90 days and today + 3 days are kept. Older plans are removed from storage and the manifest on the next run.
- **Public access is acceptable.** Creatives are opened by direct storage.googleapis.com URLs, so the bucket is publicly readable. If org policy forbids this, access must be granted to the consuming identity instead.
- **Single execution at a time.** Overlapping runs would compete for the manifest, so a long run (e.g. the first one) should finish before the next scheduled start.

### What one run does

| Step | Description |
|---|---|
| 1. download_order_initial | Selects plans where recordStatus = ACTIVE, stage IN (IN_DELIVERY, COMPLETED, ARCHIVED), and endDate is between today − 90 days and today + 3 days. Reads each plan and keeps one row per main-creative download URL. |
| 2. download_order_final | Removes rows already in creatives_storage_manifest with the same creatives_join_key and download_url. |
| 3. Cleanup | Deletes stored files that are no longer in download_order_initial. Then deletes empty folder placeholders. |
| 4. Download | Streams each file from /assets/{id} to gs://loreal-agent-creatives/creatives/{mediaplan_code}/{placement}/{phase}/{herkules_creative_name}.{ext}. |
| 5. Manifest | Overwrites groupm-poland-gds-reports.loreal_analytics.creatives_storage_manifest with download_order_initial. Failed downloads are left out, so the next run retries them. |

Logs are structured JSON. In Cloud Logging, filter on jsonPayload.message, for example "download_order_initial built" or "run finished".

#### Rules applied
- **Main version:** the ad-level assets[]. reformats[] are other aspect ratios and are skipped. If an ad has no ad-level asset, the job uses a reformat whose aspectRatio is main. The naming value comes from ads[].naming[], or from the first reformat naming when the ad has none (common for YouTube). Assigned add-ons, such as TikTok Display Card, are processed as separate ads.
- **mediaplan_code:** taken from the end of the plan name, for example ..._OCT-NOV-2026_PL_505 → 2026-pl-505. Real Herkules plan names end with _PL_505, so taking only the text after the last underscore would return 505. The job therefore reads YYYY_CC_N from the end of the name. This matches custom_rpt_media-plans.herkules_id after lowercasing and changing _ to -.
- **Phase:** youtube → awareness-consideration. Otherwise, a value containing conversion, cve or cva → conversion; consideration → consideration; and awareness → awareness. Anything else becomes other. dbt uses the same fallback.
- **Uniqueness:** creatives_join_key must be unique for Power BI's *:1 relationship. If two Herkules ads have the same key, for example ppla1 in both "consideration (BS)" and "consideration (Partner)", the job keeps the first one. It logs the dropped duplicates with duplicate_keys_dropped.
- **File extension:** taken from Content-Disposition in the download response, so target_file_name, gcs_url and sharepoint_url are filled when the file is downloaded.
- **Rate limits:** the job runs downloads one at a time and keeps them under 30 per minute, as required by the API. It follows Retry-After and refreshes the 15-minute token automatically. With many new files, the first run can take a few hours; later runs download only new or changed files.

### Setup (Cloud Shell)

#### 0. Variables
```bash
export PROJECT_ID=groupm-poland-gds-reports
export REGION=europe-west1
export JOB=herkules-creatives-sync
export SA_NAME=herkules-creatives-sync
export SA=${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com
export BUCKET=loreal-agent-creatives
export REPO=cloud-run-jobs
gcloud config set project $PROJECT_ID
```

#### 1. Enable APIs
```bash
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com secretmanager.googleapis.com \
  cloudscheduler.googleapis.com bigquery.googleapis.com storage.googleapis.com
```

#### 2. Service account and permissions
```bash
gcloud iam service-accounts create $SA_NAME --display-name="Herkules creatives sync"
# BigQuery: run queries + write the manifest table
gcloud projects add-iam-policy-binding $PROJECT_ID \
  --member="serviceAccount:$SA" --role="roles/bigquery.jobUser"
bq add-iam-policy-binding --member="serviceAccount:$SA" \
  --role="roles/bigquery.dataEditor" ${PROJECT_ID}:loreal_analytics
```

#### 3. Bucket (public read)
```bash
gcloud storage buckets create gs://$BUCKET --location=EU --uniform-bucket-level-access
gcloud storage buckets add-iam-policy-binding gs://$BUCKET \
  --member="serviceAccount:$SA" --role="roles/storage.objectAdmin"
# Make files publicly readable (storage.googleapis.com URLs)
gcloud storage buckets add-iam-policy-binding gs://$BUCKET \
  --member="allUsers" --role="roles/storage.objectViewer"
```
If the last command fails with a _public access prevention_ error, an org policy blocks public buckets. Ask the GCP admin for an exception, or give the agent's identity roles/storage.objectViewer instead.

#### 4. Client secret in Secret Manager
```bash
read -s -p "Herkules client secret: " HERKULES_SECRET; echo
printf '%s' "$HERKULES_SECRET" | gcloud secrets create herkules-client-secret \
  --replication-policy=automatic --data-file=-
unset HERKULES_SECRET
gcloud secrets add-iam-policy-binding herkules-client-secret \
  --member="serviceAccount:$SA" --role="roles/secretmanager.secretAccessor"
```

#### 5. Build the image
Upload main.py, requirements.txt and Dockerfile to one Cloud Shell folder, then run:
```bash
gcloud artifacts repositories create $REPO --repository-format=docker --location=$REGION || true
gcloud builds submit --tag ${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO}/${JOB}:latest .
```

#### 6. Create the job
```bash
gcloud run jobs create $JOB \
  --image=${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO}/${JOB}:latest \
  --region=$REGION \
  --service-account=$SA \
  --tasks=1 --max-retries=0 \
  --task-timeout=24h \
  --memory=1Gi --cpu=1 \
  --set-env-vars=HERKULES_API_URL=https://hub.herkulesworks.com/api/v1,HERKULES_CLIENT_ID=73b89296-cef3-4823-bf38-80a89f66ec11,GCS_BUCKET=$BUCKET,GCS_PREFIX=creatives,BQ_MANIFEST_TABLE=${PROJECT_ID}.loreal_analytics.creatives_storage_manifest,BQ_LOCATION=europe-west3 \
  --set-secrets=HERKULES_CLIENT_SECRET=herkules-client-secret:latest
```
BQ_LOCATION must match the location of the loreal_analytics dataset. Check it with `bq show --format=prettyjson ${PROJECT_ID}:loreal_analytics | grep location`.

#### 7. Test run (no writes), then the real run
```bash
# dry run: builds both download orders and logs them; no GCS / BigQuery writes
gcloud run jobs execute $JOB --region=$REGION --update-env-vars=DRY_RUN=true --wait
# real run
gcloud run jobs execute $JOB --region=$REGION --update-env-vars=DRY_RUN=false --wait
```
Check the results:
```bash
gcloud logging read "resource.type=cloud_run_job AND resource.labels.job_name=$JOB" \
  --limit=50 --format="value(jsonPayload.message, jsonPayload)"
bq query --use_legacy_sql=false \
  "SELECT standardized_placement, COUNT(*) n FROM \`${PROJECT_ID}.loreal_analytics.creatives_storage_manifest\` GROUP BY 1"
gcloud storage ls -r gs://$BUCKET/creatives/ | head
```

#### 8. Schedule it daily
```bash
gcloud iam service-accounts create herkules-scheduler || true
gcloud run jobs add-iam-policy-binding $JOB --region=$REGION \
  --member="serviceAccount:herkules-scheduler@${PROJECT_ID}.iam.gserviceaccount.com" \
  --role="roles/run.invoker"
gcloud scheduler jobs create http ${JOB}-daily --location=$REGION \
  --schedule="0 21 * * *" --time-zone="Europe/Warsaw" \
  --uri="https://run.googleapis.com/v2/projects/${PROJECT_ID}/locations/${REGION}/jobs/${JOB}:run" \
  --http-method=POST \
  --oauth-service-account-email=herkules-scheduler@${PROJECT_ID}.iam.gserviceaccount.com
```

#### Updating the code
Edit main.py, then rebuild the image (step 5) and point the job to it:
```bash
gcloud run jobs update $JOB --region=$REGION \
  --image=${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO}/${JOB}:latest
```

### Configuration reference

| Env var | Default |
|---|---|
| HERKULES_API_URL | https://hub.herkulesworks.com/api/v1 |
| HERKULES_CLIENT_ID / HERKULES_CLIENT_SECRET | required (secret from Secret Manager) |
| GCS_BUCKET / GCS_PREFIX | loreal-agent-creatives / creatives |
| BQ_MANIFEST_TABLE | groupm-poland-gds-reports.loreal_analytics.creatives_storage_manifest |
| BQ_LOCATION | EU |
| LOOKBACK_DAYS / LOOKAHEAD_DAYS | 90 / 3 |
| DRY_RUN | false |

### Known limitations
- The API has no file-change marker. If Herkules replaces a file under the same asset ID, the stored copy is not refreshed. To force a full refresh, empty the manifest table.
- The SharePoint URL only follows the expected folder pattern. No files are written to SharePoint yet.
