# JiraPipe

**Zero-egress Customer-VPC Docker and GitHub Action runner syncing Jira & JSM Cloud into Postgres, Parquet, and BigQuery.**

JiraPipe runs entirely inside your own VPC, Kubernetes cluster, or GitHub Actions runner. Your Jira API tokens and warehouse credentials never leave your infrastructure, with **zero outbound phone-home** and flat-rate offline Ed25519 licensing (no per-row MAR tax or Jira seat multiplier).

## Architecture Guarantees

- **Zero Outbound Phone-Home:** Only communicates with your configured Jira Cloud site (`*.atlassian.net`) and your target warehouse or local Parquet directory.
- **Jira Cloud v3 Pagination & Backoff:** Uses `POST /rest/api/3/search/jql` (`nextPageToken`), respects `429 Retry-After` headers, and sub-paginates `/rest/api/3/issue/{key}/changelog` and `/worklog` when issues exceed 100 entries.
- **Initial State Reconstruction:** Synthesizes `issue_created` rows (`is_initial_state = true`) alongside every changelog delta in `issue_field_history`, so time-in-status and historical sprint/assignee queries work accurately from Day 1.
- **Automatic `customfield_*` DDL Evolution:** Detects new Jira custom fields and evolves Postgres columns (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS`), BigQuery schemas (`update_table`), and Parquet Arrow schemas without breaking incremental runs.
- **Idempotent Watermark Cursors:** Overlaps incremental windows by 5 minutes (converted into the Jira user timezone) and upserts by primary key across all tables for zero duplicate rows.

## Normalized Output Tables

| Table | Primary Key | Contents |
|---|---|---|
| `issues` | `issue_id` | Core Jira issue fields, sprint pointer, ADF-flattened description, `custom_fields_json`, plus dynamic `customfield_*` columns (Team/Scale) |
| `issue_field_history` | `history_id` | Full field-level changelog plus reconstructed initial `issue_created` rows (`Team`/`Scale`) |
| `sprints` | `sprint_id` | Sprint metadata, state, board ID, start/end/complete timestamps |
| `worklogs` | `worklog_id` | Issue worklogs and time spent in seconds |
| `custom_fields` | `field_id` | Jira custom field catalog (`name`, `schema_type`, `schema_custom`) |
| `jsm_sla_cycles` | `sla_cycle_id` | Completed and ongoing JSM SLA breach/pause/elapsed metrics (`Team`/`Scale`, `--include-jsm-slas`) |

## Quick Start

### 1. Free Local Audit (MAR & Cost Estimator)

Estimate trailing-30-day Jira changelog MAR and Alpha Serve seat cost before buying a license:

```bash
docker run --rm \
  -e JIRA_SITE_URL="https://your-org.atlassian.net" \
  -e JIRA_EMAIL="bot@your-org.com" \
  -e JIRA_API_TOKEN="your-api-token" \
  ghcr.io/theoaklabs/jirapipe:v1 audit --projects "ENG,SUP"
```

### 2. Sync to DuckDB-Ready Parquet

```bash
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD/out:/data/out" \
  -e JIRA_SITE_URL="https://your-org.atlassian.net" \
  -e JIRA_EMAIL="bot@your-org.com" \
  -e JIRA_API_TOKEN="your-api-token" \
  -e JIRAPIPE_LICENSE_KEY="JP1...." \
  ghcr.io/theoaklabs/jirapipe:v1 sync \
    --projects "ENG" \
    --dest parquet \
    --output-dir /data/out
```

Query locally with DuckDB:

```sql
SELECT status_name, COUNT(*) FROM read_parquet('./out/issues/part-00000.parquet') GROUP BY 1;
```

### 3. Sync to PostgreSQL

```bash
docker run --rm \
  -e JIRA_SITE_URL="https://your-org.atlassian.net" \
  -e JIRA_EMAIL="bot@your-org.com" \
  -e JIRA_API_TOKEN="your-api-token" \
  -e POSTGRES_DSN="postgresql://user:pass@db.internal:5432/analytics" \
  -e JIRAPIPE_LICENSE_KEY="JP1...." \
  ghcr.io/theoaklabs/jirapipe:v1 sync \
    --projects "ENG,SUP" \
    --dest postgres \
    --include-jsm-slas
```

### 4. Sync to BigQuery

```bash
docker run --rm \
  -v "$PWD/gcp-sa.json:/secrets/gcp-sa.json:ro" \
  -e GOOGLE_APPLICATION_CREDENTIALS="/secrets/gcp-sa.json" \
  -e JIRA_SITE_URL="https://your-org.atlassian.net" \
  -e JIRA_EMAIL="bot@your-org.com" \
  -e JIRA_API_TOKEN="your-api-token" \
  -e BQ_PROJECT="my-gcp-project" \
  -e BQ_DATASET="jirapipe" \
  -e JIRAPIPE_LICENSE_KEY="JP1...." \
  ghcr.io/theoaklabs/jirapipe:v1 sync --dest bigquery --include-jsm-slas
```

### 5. GitHub Actions Scheduled Runner

Copy [examples/github-actions/jirapipe-sync.yml](examples/github-actions/jirapipe-sync.yml) into your repository as `.github/workflows/jirapipe-sync.yml` and configure repository secrets.

## Offline Ed25519 Licensing Tiers

| Tier | Price | Issue Limit | Included Capabilities |
|---|---|---|---|
| **Free** | `$0` | `1,000` issues | `jirapipe audit`, sync of `issues`, `sprints`, `worklogs`, and `custom_fields` |
| **Starter** | `$49/mo` | `50,000` issues | Basic sync, unlimited Jira seats, all 3 destinations |
| **Team** | `$119/mo` | `250,000` issues | Full `issue_field_history` reconstruction, `customfield_*` auto-DDL, JSM SLAs |
| **Scale** | `$249/mo` | Unlimited | Unlimited issues & multi-site + priority support |

## License

JiraPipe is source-available under the [Oak Labs LLC Source-Available License](LICENSE). Anyone may clone, inspect, and audit the source code and run Free Mode (`jirapipe audit` and sync of `issues`, `sprints`, `worklogs`, and `custom_fields` up to 1,000 issues) for free. Paid tiers require a signed offline Ed25519 license key from Oak Labs LLC; bypassing license checks or hosting JiraPipe as a competing service is prohibited.

Docs & Pricing: [https://www.theoaklabs.com/jirapipe](https://www.theoaklabs.com/jirapipe)
Repository: [https://github.com/theoaklabs/jirapipe](https://github.com/theoaklabs/jirapipe)
Support & Licensing: [support@theoaklabs.com](mailto:support@theoaklabs.com)
