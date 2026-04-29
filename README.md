# 🏥 Hospital ETL Pipeline

> A robust, modular ETL pipeline for processing hospital healthcare datasets using Databricks — designed for production-grade performance, maintainability, and scalable data orchestration.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Setup Guide](#setup-guide)
  - [1. Import the Notebook](#1-import-the-notebook)
  - [2. Configure the Cluster](#2-configure-the-cluster)
  - [3. Create the Databricks Job](#3-create-the-databricks-job)
  - [4. Run the Pipeline](#4-run-the-pipeline)
  - [5. Review Results](#5-review-results)
- [Best Practices](#best-practices)
- [Troubleshooting](#troubleshooting)
- [Additional Resources](#additional-resources)

---

## Overview

The **Hospital ETL Pipeline** is a production-ready data engineering solution built on the Databricks platform. It implements the full Extract, Transform, Load (ETL) lifecycle to process and manage healthcare datasets efficiently across ingestion, transformation, and storage stages.

The pipeline is orchestrated via a Databricks Job named **`Hospital Job`**, which runs the **`healthcare_pipeline`** notebook as its core task. The system is designed with the following principles in mind:

- **Modularity** — Each stage of the pipeline is independently testable and replaceable.
- **Maintainability** — Clean separation of concerns makes the codebase easy to update and extend.
- **Observability** — Built-in logging and run-level monitoring via the Databricks Jobs interface.
- **Deployment Readiness** — Supports both scheduled and manual trigger modes, with optional Git-backed version control for reproducibility.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Databricks Workspace                    │
│                                                             │
│   ┌──────────────┐    ┌───────────────────────────────┐    │
│   │  Git Source  │───▶│     healthcare_pipeline        │    │
│   │ (Optional)   │    │         Notebook               │    │
│   └──────────────┘    └──────────────┬────────────────┘    │
│                                      │                      │
│                          ┌───────────▼────────────┐        │
│                          │     Hospital Job        │        │
│                          │  (Databricks Workflow)  │        │
│                          └───────────┬────────────┘        │
│                                      │                      │
│              ┌───────────────────────┼──────────────┐      │
│              ▼                       ▼              ▼      │
│         ┌─────────┐           ┌──────────┐   ┌──────────┐  │
│         │ Extract │           │Transform │   │   Load   │  │
│         │  Stage  │           │  Stage   │   │  Stage   │  │
│         └─────────┘           └──────────┘   └──────────┘  │
└─────────────────────────────────────────────────────────────┘
```

| Component | Description |
|---|---|
| `healthcare_pipeline` | Core Databricks notebook containing all ETL logic |
| `Hospital Job` | Databricks Workflow that orchestrates notebook execution |
| Cluster | Managed Databricks compute resource for processing |
| Git Integration | Optional source control for versioned notebook execution |

---

## Prerequisites

Before setting up the pipeline, ensure the following are in place:

### 1. Databricks Workspace Access
You must have access to a Databricks workspace with sufficient permissions to:
- Create and manage clusters
- Create and trigger jobs/workflows
- Import and edit notebooks

### 2. Cluster Resources
Plan your cluster configuration based on the expected data volume. For typical hospital datasets, a standard multi-node cluster with autoscaling enabled is recommended.

### 3. Source Data Access
Ensure that your data sources (e.g., databases, blob storage, ADLS, S3) are accessible from the Databricks environment and that any required credentials or mount points are configured.

### 4. GitHub Repository *(Optional)*
If you intend to use Git-backed notebooks for version control, have a GitHub (or other supported Git provider) repository ready with the notebook committed and accessible.

---

## Setup Guide

Follow the steps below to deploy and run the Hospital ETL Pipeline from scratch.

---

### 1. Import the Notebook

1. Download or clone the `healthcare_pipeline` notebook from your source repository (GitHub, local machine, or other Git provider).
2. Log in to your Databricks workspace.
3. In the left sidebar, navigate to **Workspace**.
4. Click the dropdown next to your target folder and select **Import**.
5. Choose one of the following options:
   - **Upload file** — Upload the `.ipynb` or `.py` notebook file directly.
   - **Import from URL** — Provide the raw file URL from GitHub.
   - **Git integration** — Link directly to your Git repository (recommended for production).
6. Confirm the notebook appears in your workspace under the intended path.

> **Tip:** Keep notebooks organized in a structured folder hierarchy, e.g., `/Repos/<username>/hospital-etl/notebooks/`.

---

### 2. Configure the Cluster

1. In the Databricks sidebar, navigate to **Compute**.
2. Click **Create Cluster**.
3. Configure the following settings:

   | Setting | Recommendation |
   |---|---|
   | Cluster Name | `hospital-etl-cluster` |
   | Cluster Mode | Standard or Single Node (based on workload) |
   | Databricks Runtime | Latest LTS version with ML or standard runtime |
   | Node Type | Memory-optimized for large datasets |
   | Autoscaling | Enable with min 2 / max 8 workers |
   | Auto-termination | Enable (e.g., 30 minutes of inactivity) |

4. Click **Create Cluster** and wait for it to reach the **Running** state before proceeding.

> **Note:** Ensure any required libraries (e.g., `pandas`, `pyspark`, custom packages) are installed on the cluster via the **Libraries** tab.

---

### 3. Create the Databricks Job

1. In the sidebar, click **Workflows** (or **Jobs & Pipelines**).
2. Click **Create Job**.
3. Set the job name to **`Hospital Job`**.
4. Under the **Tasks** tab, configure the first task:

   | Field | Value |
   |---|---|
   | Task Name | `run_healthcare_pipeline` |
   | Task Type | Notebook |
   | Notebook Path | Path to your `healthcare_pipeline` notebook |
   | Cluster | Select the cluster created in Step 2 |

5. *(Optional)* Add additional tasks for modular pipeline stages, such as:
   - `validate_input_data` — Pre-run data quality checks
   - `run_unit_tests` — Automated test suite
   - `notify_on_completion` — Alerting or downstream triggers

6. *(Optional)* Configure a **schedule** for automated execution:
   - Click **Add Schedule**
   - Set the desired CRON expression or use the UI scheduler
   - Configure timezone as needed

7. Click **Create** to save the job.

---


### 4. Run the Pipeline

**Manual Trigger:**
1. Navigate to **Workflows** and select **Hospital Job**.
2. Click **Run Now** to trigger an immediate execution.
3. The run will appear in the **Runs** tab with a status indicator.

**Scheduled Trigger:**
- If a schedule was configured in Step 3, the job will trigger automatically at the defined intervals.
- No manual action is required.

**Monitoring the Run:**
- Click into the active run to view real-time task progress.
- Expand individual tasks to inspect notebook output, logs, and error traces.
- The run status will display as `Running`, `Succeeded`, or `Failed`.

---

### 5. Review Results

1. Once the job completes, navigate to the **Runs** tab of **Hospital Job**.
2. Click on the most recent run entry to open the run details.
3. Review the following:
   - **Task output** — Notebook cell outputs, print statements, and display tables
   - **Cluster logs** — Driver and executor logs for performance diagnostics
   - **Metrics** — Duration, data rows processed, and resource utilization
4. Validate the output data against expected schemas and record counts in your target storage layer.

> If the job fails, refer to the [Troubleshooting](#troubleshooting) section below.

---

## Best Practices

| Category | Recommendation |
|---|---|
| **Version Control** | Always use Git integration in production to run versioned notebook code, not workspace copies |
| **Modularity** | Break the notebook into logical sections (ingest, transform, validate, load) or separate notebooks per stage |
| **Testing** | Add a `run_unit_tests` task before the main pipeline task to catch data quality issues early |
| **Scheduling** | Use CRON-based scheduling for regular data refreshes; align schedule with upstream data availability |
| **Secrets Management** | Store credentials and connection strings in Databricks Secrets, never hardcode them in notebooks |
| **Idempotency** | Design the pipeline to be safely re-runnable — use upserts or overwrite strategies to avoid duplicate data |
| **Alerting** | Configure email or webhook notifications on job failure under the **Notifications** tab of the job |
| **Documentation** | Comment notebook cells clearly; maintain a changelog in the repository for version history |

---

## Troubleshooting

### Notebook Fails to Execute
- Check the notebook cell output for Python/Spark error tracebacks.
- Ensure the cluster is in a **Running** state and not terminated.
- Verify that all imported libraries are installed on the cluster.

### Data Source Connection Errors
- Confirm that mount points, storage credentials, or JDBC connection strings are correctly configured.
- Check that the cluster's IAM role or service principal has read/write access to the data source.

### Git Integration Issues
- Verify the repository URL is correct and the Databricks workspace is authorized with your Git provider.
- Confirm the specified branch, tag, or commit exists in the repository.
- Check that the notebook path within the repo is accurate (case-sensitive).

### Job Not Triggering on Schedule
- Review the schedule timezone setting — mismatches can cause unexpected timing.
- Ensure the job is not in a **Paused** state; check the schedule toggle in job settings.

### Slow Performance
- Review cluster sizing — consider scaling up node type or increasing worker count.
- Enable autoscaling to dynamically adjust compute based on workload.
- Profile notebook stages to identify bottlenecks (e.g., large shuffles, unoptimized joins).

---

## Additional Resources

- [Databricks Notebooks Documentation](https://docs.databricks.com/notebooks/index.html)
- [Databricks Jobs & Workflows Documentation](https://docs.databricks.com/workflows/index.html)
- [Databricks Repos (Git Integration)](https://docs.databricks.com/repos/index.html)
- [Databricks Secrets Management](https://docs.databricks.com/security/secrets/index.html)
- [Apache Spark ETL Best Practices](https://spark.apache.org/docs/latest/)

---

*For questions, issues, or contributions, please open an issue or pull request in the project repository.*
