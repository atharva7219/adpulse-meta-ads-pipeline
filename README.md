# AdPulse — Meta Ads Data Engineering Pipeline

An end-to-end Data Engineering project that extracts advertising insights from the Meta Marketing API and processes them through a Medallion Architecture using Databricks, PySpark and Delta Lake.

## Project Overview

AdPulse is designed to automate the ingestion, transformation, validation and aggregation of Meta Ads campaign performance data.

The pipeline converts raw advertising insights into structured analytical datasets that can support campaign performance monitoring and reporting.

**Key objectives:**
- Automate Meta Marketing API data ingestion.
- Implement Bronze, Silver and Gold data layers.
- Perform data cleansing and validation using PySpark.
- Support incremental processing using watermarks.
- Implement Delta Lake MERGE operations.
- Maintain campaign history using Slowly Changing Dimension Type 2.
- Track pipeline executions through audit logging.
- Schedule pipeline execution using Databricks Jobs.

## Architecture

```text
        Meta Marketing API
                |
                v
       Python API Ingestion
       Pagination / Retry
                |
                v
       BRONZE - Raw Delta
       Raw API responses
                |
                v
       SILVER - Cleaned Delta
       Data validation
       Type casting
       Deduplication
       Quarantine
                |
                v
       GOLD - Business Delta
       Campaign aggregations
       CTR / CPC / CPM
                |
                v
       Campaign History
       SCD Type 2

  Supporting Components:
  - Watermark Management
  - Pipeline Audit Logging
  - Databricks Jobs
  - Monitoring Dashboard
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | API ingestion |
| Meta Marketing API | Advertising data source |
| Databricks | Data engineering platform |
| PySpark | Distributed transformations |
| Delta Lake | Reliable data storage and MERGE |
| SQL | Analytics and validation |
| Databricks Jobs | Pipeline scheduling |

## Medallion Architecture

### 1. Bronze Layer

Table: `adpulse_bronze.meta_ad_insights`

Responsibilities:
- Extract advertising insights from Meta Marketing API.
- Store raw advertising records.
- Capture account and ingestion metadata.
- Maintain batch identifiers and ingestion timestamps.

### 2. Silver Layer

Table: `adpulse_silver.meta_ad_insights`

Responsibilities:
- Convert metric fields into appropriate numeric types.
- Standardize date fields.
- Validate incoming records.
- Remove duplicate records using business keys.
- Separate invalid records into a quarantine table.
- Use Delta MERGE for incremental updates.

Quarantine table:

`adpulse_quarantine.invalid_meta_records`

### 3. Gold Layer

Table: `adpulse_gold.daily_campaign_performance`

Responsibilities:
- Aggregate advertising metrics at campaign and date level.
- Calculate campaign performance KPIs.
- Prepare analytical data for reporting.

Metrics include:
- Total impressions
- Total clicks
- Total spend
- CTR (Click Through Rate)
- CPC (Cost Per Click)
- CPM (Cost Per 1,000 Impressions)

## Incremental Data Processing

AdPulse uses a watermark-based processing approach.

Control table:

`adpulse_control.watermarks`

The pipeline:
1. Reads the last successful processing date.
2. Calculates the next extraction window.
3. Applies a configurable lookback period.
4. Extracts the required data.
5. Updates the watermark after successful transformations.

A lookback window helps reprocess recent dates where advertising data may have changed.

## Data Quality

The Silver transformation includes:
- Data type validation.
- Required field validation.
- Duplicate detection.
- Invalid record quarantine.

Invalid records are stored separately for investigation rather than being silently included in analytical datasets.

## Slowly Changing Dimension Type 2

Dimension table:

`adpulse_silver.dim_campaign_history`

The project implements SCD Type 2 to preserve campaign name history.

Tracked fields include:
- Account ID
- Campaign ID
- Campaign name
- Effective start date
- Effective end date
- Current record indicator

When a tracked campaign name changes, the previous version is expired and a new current version is inserted.

## Pipeline Audit Logging

Audit table:

`adpulse_control.pipeline_audit`

The pipeline records:
- Run ID
- Pipeline name
- Account ID
- Run start and end timestamps
- Execution status
- Bronze record count
- Silver record count
- Error message

Execution statuses include:
- SUCCESS
- SUCCESS_NO_DATA
- FAILED
- RUNNING

## Databricks Job Scheduling

The pipeline is configured as a scheduled Databricks Job.

The current schedule is daily at 06:00 AM in the Asia/Kolkata timezone.

The pipeline orchestration coordinates ingestion, Bronze loading, Silver transformation, Gold aggregation, campaign history updates, watermark management and audit logging.

## Project Tables

| Layer | Table |
|---|---|
| Bronze | `adpulse_bronze.meta_ad_insights` |
| Silver | `adpulse_silver.meta_ad_insights` |
| Gold | `adpulse_gold.daily_campaign_performance` |
| Quarantine | `adpulse_quarantine.invalid_meta_records` |
| SCD Type 2 | `adpulse_silver.dim_campaign_history` |
| Watermark | `adpulse_control.watermarks` |
| Audit | `adpulse_control.pipeline_audit` |
| Configuration | `adpulse_control.account_config` |

## Project Setup

### Prerequisites

- Databricks workspace.
- Python and PySpark environment.
- Meta Developer application.
- Meta Marketing API access with appropriate permissions.
- Databricks secret scope.

### Configuration

Create a Databricks secret scope and store your Meta access token securely.

Example configuration:

```python
SECRET_SCOPE = "adpulse-secrets"
SECRET_KEY = "meta-access-token"

META_TOKEN = dbutils.secrets.get(
    scope=SECRET_SCOPE,
    key=SECRET_KEY
)
```

Never hardcode or publish access tokens.

### Execution

1. Configure the Meta API credentials in Databricks Secrets.
2. Create the required control and data tables.
3. Configure the active advertising account.
4. Import the production notebook.
5. Execute the notebook sections in dependency order.
6. Validate Bronze, Silver and Gold outputs.
7. Configure the Databricks Job schedule.

## Validation

The project has been tested with real Meta Ads API data.

A historical replay successfully processed:
- 7 extracted API records.
- 7 Bronze records inserted.
- 7 Silver records.
- 7 Gold campaign-day records.
- 0 quarantined records.

Initial duplicate-key checks returned zero duplicates in Silver and Gold, and no duplicate current SCD2 campaign records.

## Future Improvements

- Expand campaign history to track additional campaign attributes.
- Add automated data quality expectations.
- Improve monitoring and alerting.
- Add automated unit and integration tests.
- Implement CI/CD deployment.
- Add more advanced campaign performance analytics.
- Support multiple advertising accounts.

## Author

**AdPulse — Meta Ads Data Engineering Pipeline**

Built as a hands-on Data Engineering portfolio project using Databricks, PySpark and Delta Lake.

