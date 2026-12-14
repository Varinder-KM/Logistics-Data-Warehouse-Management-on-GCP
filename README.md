# Logistics Data Warehouse Management on GCP

An automated batch data pipeline that ingests daily logistics CSV files
from Google Cloud Storage, orchestrates processing with Cloud Composer
(Apache Airflow), loads the data into partitioned Hive tables on
Dataproc, and archives successfully processed files.

## Project Overview

A new logistics CSV file is received each day. The Airflow DAG
coordinates the end-to-end workflow, checks for the input file, ensures
that the Dataproc cluster is available, runs the Hive operations, and
archives the input file after successful processing.

## Architecture

![Logistics Data Warehouse Management Architecture](architecture.png)

The architecture diagram is available in
[`architecture.png`](architecture.png).

## Technology Stack

-   **Google Cloud Storage (GCS):** Stores incoming CSV files and
    archived files.
-   **Cloud Composer:** Managed Apache Airflow environment for workflow
    orchestration.
-   **Apache Airflow:** Schedules and coordinates pipeline tasks.
-   **Google Cloud Dataproc:** Provides the managed cluster for Hive
    processing.
-   **Apache Hive:** Creates staging and partitioned target tables and
    loads the data.

## Repository Contents

  -----------------------------------------------------------------------
  File                                Description
  ----------------------------------- -----------------------------------
  `logistics_data_management.py`      Python source for the logistics
                                      data pipeline / workflow
                                      configuration.

  `architecture.png`                  High-level architecture diagram of
                                      the solution.
  -----------------------------------------------------------------------

## Workflow

1.  **Check for input data** -- Verify that a new logistics CSV file is
    available in the GCS input location.
2.  **Check Dataproc cluster** -- Reuse the existing
    `logisticsdatacluster` cluster when available; create it if it does
    not exist.
3.  **Create Hive database** -- Ensure that the `logistic_db` database
    exists.
4.  **Create staging table** -- Prepare the staging table for the
    incoming CSV data.
5.  **Create partitioned target table** -- Prepare the target Hive table
    partitioned by `delivery_date`.
6.  **Load partitioned data** -- Configure dynamic partitioning and load
    the data into the target table.
7.  **Archive the input file** -- Move the successfully processed CSV
    file from the input location to the archive location.

## GCS Layout

The project uses the GCS bucket:

`logistics_data_management`

The workflow uses these logical locations:

-   `Input_data/` -- incoming daily logistics CSV files.
-   `Archive/` -- files moved here after successful processing.

The input file naming convention used by the workflow is based on the
`logistics_` prefix.

## Airflow DAG

The DAG is named `hive_load_airflow_dag` and is configured for daily
execution.

The workflow includes these task stages:

-   `file_checking`
-   `creating_cluster_if_not_exists`
-   `Creating_database`
-   `Creating_stage_table`
-   `Creating_parallel_table`
-   `set_hive_properties_and_load_partitioned`
-   `move_to_archive`

## Demonstration

▶️ **Project Demonstration:** [Watch the YouTube
demo](https://youtu.be/nSOQvO7MiaU?si=awfTzx1NRuPXrZZT)

Replace the placeholder above with the shareable YouTube URL for the
project walkthrough.

## Notes

-   The Dataproc cluster is intended to be reused rather than recreated
    for every daily run.
-   Hive partitions are created using the `delivery_date` field.
-   The input file is archived after the processing workflow completes
    successfully.
-   Update project-specific GCP resource names, paths, schedules, and
    configuration values before deploying this workflow in another
    environment.

## Author

**Varinder Kumar**
