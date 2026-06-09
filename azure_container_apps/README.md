# Azure Container Apps Jobs

This repo can run as a scheduled Azure Container Apps Job instead of ADF + Azure Batch.

## What This Container Runs

By default the image runs:

```bash
python -m pipelines.curated_to_consumption.run_all --incremental
```

You can override the command in Azure if you need a backfill or dry run.

## Files

- `Dockerfile`: Linux container image with Python 3.11, `pyodbc`, and ODBC Driver 18
- `azure_container_apps/run_job.sh`: small entrypoint wrapper
- `azure_container_apps/.env.containerapps.template`: example runtime environment variables

## Local Build

```bash
docker build -t lf-v4-run-all:latest .
```

## Local Run

```bash
docker run --rm --env-file azure_container_apps/.env.containerapps.template lf-v4-run-all:latest
```

## Azure Shape

1. Create an Azure Container Registry.
2. Build and push the image.
3. Create an Azure Container Apps environment.
4. Create a scheduled Container Apps Job that runs once per day.
5. Add the SQL and ADLS settings as secrets and environment variables.

## Example Azure CLI Flow

Replace the placeholder values first.

```bash
az group create --name <resource-group> --location <location>

az acr create \
  --resource-group <resource-group> \
  --name <acr-name> \
  --sku Basic

az acr build \
  --registry <acr-name> \
  --image lf-v4-run-all:latest \
  .

az containerapp env create \
  --name <container-apps-env> \
  --resource-group <resource-group> \
  --location <location>

az containerapp job create \
  --name lf-v4-run-all \
  --resource-group <resource-group> \
  --environment <container-apps-env> \
  --trigger-type Schedule \
  --cron-expression "0 2 * * *" \
  --replica-timeout 14400 \
  --replica-retry-limit 1 \
  --parallelism 1 \
  --replica-completion-count 1 \
  --image <acr-name>.azurecr.io/lf-v4-run-all:latest \
  --cpu 2.0 \
  --memory 4Gi
```

Container Apps scheduled jobs use UTC cron expressions.

## Add Secrets And Environment Variables

Use secrets for sensitive values like `SQL_PASSWORD` and `ADLS_ACCOUNT_KEY`.

Example:

```bash
az containerapp job secret set \
  --name lf-v4-run-all \
  --resource-group <resource-group> \
  --secrets sql-password="<sql-password>" adls-key="<adls-account-key>"
```

Then set env vars:

```bash
az containerapp job update \
  --name lf-v4-run-all \
  --resource-group <resource-group> \
  --set-env-vars \
    SQL_SERVER=<server>.database.windows.net \
    SQL_DATABASE=<database> \
    SQL_USERNAME=<username> \
    SQL_PASSWORD=secretref:sql-password \
    ADLS_ACCOUNT_NAME=<storage-account> \
    ADLS_ACCOUNT_KEY=secretref:adls-key \
    USE_MANAGED_IDENTITY=false
```

If you use managed identity instead of account keys/passwords, assign the Container Apps Job identity access to:

- Azure SQL
- ADLS Gen2 / Blob storage

and set:

```text
USE_MANAGED_IDENTITY=true
```

## Override The Command

For a backfill:

```bash
az containerapp job update \
  --name lf-v4-run-all \
  --resource-group <resource-group> \
  --command "python" \
  --args "-m" "pipelines.curated_to_consumption.run_all" "--start" "2026-05-01" "--end" "2026-05-07" "--triggered-by" "backfill"
```

To restore the daily incremental command:

```bash
az containerapp job update \
  --name lf-v4-run-all \
  --resource-group <resource-group> \
  --command "python" \
  --args "-m" "pipelines.curated_to_consumption.run_all" "--incremental"
```

## Operational Notes

- The job regenerates the feature catalog and uploads it to `$web/Load_forecasting_feature_catalog.html`.
- Choose CPU and memory based on the longest `run_all` execution path. Start with `2 vCPU / 4 GiB` and tune after a few runs.
- `replica-timeout` should be set higher than your normal maximum runtime.
- If the job grows substantially, Container Apps Jobs is still simpler than ADF + Batch for a single scheduled Python workload.
