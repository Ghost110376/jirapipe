# JiraPipe

**Zero-egress Customer-VPC Docker and GitHub Action runner syncing Jira & JSM Cloud into Postgres, Parquet, S3/R2, BigQuery, and Snowflake.**

JiraPipe runs entirely inside your own VPC, Kubernetes cluster, or GitHub Actions runner. Your Jira API tokens and warehouse credentials never leave your infrastructure, with **zero outbound phone-home** and flat-rate offline Ed25519 licensing (no per-row MAR tax or Jira seat multiplier).

## Architecture Guarantees

- **Zero Outbound Phone-Home:** Only communicates with your configured Jira Cloud site (`*.atlassian.net` or scoped `api.atlassian.com/ex/jira/{cloudId}`) and your target destination. Verify every host live with `--log-http-hosts`.
- **Jira Cloud v3 Pagination & Backoff:** Uses `POST /rest/api/3/search/jql` (`nextPageToken`), respects `429 Retry-After` headers, pre-filters JSM projects before SLA calls, and sub-paginates `/rest/api/3/issue/{key}/changelog` and `/worklog`.
- **Initial State Reconstruction:** Synthesizes `issue_created` rows (`is_initial_state = true`) alongside every changelog delta in `issue_field_history`, so time-in-status and historical sprint/assignee queries work accurately from Day 1.
- **Deterministic `customfield_*` DDL Evolution:** Infers column types deterministically from `/rest/api/3/field` metadata and evolves Postgres, BigQuery, Snowflake, and Parquet schemas cleanly without cross-batch type drift.
- **O(N) Staging & Atomic Compaction:** Batches Parquet/S3 fragments and single-pass BigQuery/Snowflake `MERGE` statements inside `finalize()` instead of rewriting targets per 100-row chunk.
- **Scoped Token & Service Account Auth:** Supports `--scoped-token` / `--cloud-id` and `--auth-mode bearer` alongside classic email + API token Basic Auth.

## Normalized Output Tables (Unlocked on All Tiers)

| Table | Primary Key | Contents |
|---|---|---|
| `issues` | `issue_id` | Core Jira issue fields, sprint pointer, ADF-flattened description, `custom_fields_json`, plus dynamic `customfield_*` columns |
| `issue_field_history` | `history_id` | Full field-level changelog plus reconstructed initial `issue_created` rows (`is_initial_state`) |
| `sprints` | `sprint_id` | Sprint metadata, state, board ID, start/end/complete timestamps |
| `worklogs` | `worklog_id` | Issue worklogs and time spent in seconds |
| `custom_fields` | `field_id` | Jira custom field catalog (`name`, `schema_type`, `schema_custom`) |
| `jsm_sla_cycles` | `sla_cycle_id` | Completed and ongoing JSM SLA breach/pause/elapsed metrics (`--include-jsm-slas`) |

## Analytics Starter Pack (`sql/`)

Drop-in queries compatible with DuckDB (on Parquet/S3), PostgreSQL, BigQuery, and Snowflake:

- [`sql/time_in_status.sql`](sql/time_in_status.sql): Exact hours and days per status using `is_initial_state = TRUE` + `LEAD()`.
- [`sql/cycle_and_lead_time.sql`](sql/cycle_and_lead_time.sql): Lead time (`created_at -> resolved_at`) and active cycle time (`In Progress -> resolved_at`).
- [`sql/sprint_velocity_carryover.sql`](sql/sprint_velocity_carryover.sql): Completed vs carryover issues and logged hours per sprint.
- [`sql/jsm_sla_compliance.sql`](sql/jsm_sla_compliance.sql): Breach rate, compliance percentage, and average elapsed vs goal minutes by SLA name.

## Quick Start

### 1. Free Local MAR & Cost Audit

Estimate trailing-30-day Jira changelog MAR, incremental Fivetran impact, and Alpha Serve seat cost before buying a license:

```bash
docker run --rm \
  -e JIRA_SITE_URL="https://your-org.atlassian.net" \
  -e JIRA_EMAIL="bot@your-org.com" \
  -e JIRA_API_TOKEN="your-api-token" \
  ghcr.io/theoaklabs/jirapipe:v1 audit --projects "ENG,SUP" --log-http-hosts
```

### 2. Free Sandbox Sync (All 6 Tables, Any Destination up to 1,500 Issues)

Test initial-state history, custom fields, and JSM SLAs on recent tickets with `--since-days 14` and zero license key:

```bash
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD/out:/data/out" \
  -e JIRA_SITE_URL="https://your-org.atlassian.net" \
  -e JIRA_EMAIL="bot@your-org.com" \
  -e JIRA_API_TOKEN="your-api-token" \
  ghcr.io/theoaklabs/jirapipe:v1 sync \
    --projects "ENG" \
    --since-days 14 \
    --dest parquet \
    --output-dir /data/out \
    --log-http-hosts
```

### 3. Sync to S3 / Cloudflare R2 / MinIO Parquet (Recommended for CI & DuckDB)

Persists `_jirapipe_state.json` and partitioned Parquet directly in object storage:

```bash
docker run --rm \
  -e JIRA_SITE_URL="https://your-org.atlassian.net" \
  -e JIRA_EMAIL="bot@your-org.com" \
  -e JIRA_API_TOKEN="your-api-token" \
  -e AWS_ACCESS_KEY_ID="..." \
  -e AWS_SECRET_ACCESS_KEY="..." \
  -e AWS_REGION="us-east-1" \
  -e JIRAPIPE_S3_URI="s3://my-analytics-bucket/jirapipe" \
  -e JIRAPIPE_LICENSE_KEY="JP1...." \
  ghcr.io/theoaklabs/jirapipe:v1 sync --dest s3 --include-jsm-slas
```

### 4. Sync to PostgreSQL, BigQuery, or Snowflake

- **Postgres:** `--dest postgres` with `POSTGRES_DSN`
- **BigQuery (`Team`/`Scale`):** `--dest bigquery` with `BQ_PROJECT`, `BQ_DATASET`, and `GOOGLE_APPLICATION_CREDENTIALS`
- **Snowflake (`Team`/`Scale`):** `--dest snowflake` with `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE`, and RSA key-pair (`SNOWFLAKE_PRIVATE_KEY_PATH`)

### 5. GitHub Actions Scheduled Runner

Use JiraPipe natively via the root GitHub Action (`uses: theoaklabs/jirapipe@v1`) or copy [examples/github-actions/jirapipe-sync.yml](examples/github-actions/jirapipe-sync.yml) into `.github/workflows/jirapipe-sync.yml`.

## 30-Second Security Verification (Zero-Trust / InfoSec)

1. **Verify Signed Image Provenance & SBOM:**
   ```bash
   gh attestation verify oci://ghcr.io/theoaklabs/jirapipe:v1 --owner theoaklabs
   ```
2. **Audit Outbound Egress Live:** Pass `--log-http-hosts` to confirm every HTTP request goes strictly to your Jira Cloud host.
3. **Self-Build in 60 Seconds:** Prefer building inside your own registry?
   ```bash
   docker build -t internal/jirapipe https://github.com/theoaklabs/jirapipe.git#v1.1.0
   ```
4. **Least-Privilege Jira Token:** Create a dedicated Jira user/bot with **Browse Projects** read-only access only (or pass `--scoped-token` / `--cloud-id`). Never use a Jira Admin token.

## Scale-Gated Offline Licensing Tiers (100% Features Included)

Every tier unlocks **all 6 normalized tables**, `is_initial_state` changelog reconstruction, `customfield_*` DDL evolution, and JSM SLAs:

| Tier | Pricing | Issue Cap | Destinations |
|---|---|---|---|
| **Free Sandbox** | `$0` (no card) | `1,500` issues | Parquet, S3/R2, Postgres, BigQuery, Snowflake |
| **Starter** | `$49/mo` (`$490/yr`) | `25,000` issues (`1` site) | Parquet, S3/R2, Postgres |
| **Team** | `$119/mo` (`$1,190/yr`) | `250,000` issues (`3` sites) | All 5 destinations (adds BigQuery & Snowflake) |
| **Scale** | `$249/mo` (`$2,490/yr`) | Unlimited issues & sites | All 5 destinations + priority async support |

*Annual keys last 370 days so DevOps teams rotate CI secrets once per year. Monthly keys emit a 7-day warning prior to expiry.*

## License

JiraPipe is source-available under the [Oak Labs LLC Source-Available License](LICENSE). Anyone may clone, inspect, and audit the source code and run Free Sandbox mode (`jirapipe audit` and full-schema sync up to 1,500 issues) for free. Paid tiers require a signed offline Ed25519 license key from Oak Labs LLC; bypassing license checks or hosting JiraPipe as a competing service is prohibited.

Docs & Pricing: [https://www.theoaklabs.com/jirapipe](https://www.theoaklabs.com/jirapipe)
Repository: [https://github.com/theoaklabs/jirapipe](https://github.com/theoaklabs/jirapipe)
Support & Licensing: [support@theoaklabs.com](mailto:support@theoaklabs.com)
