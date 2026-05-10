# 🌍 World Bank Data ETL Pipeline (R)

A robust, config-driven ETL pipeline built in R, implementing a **Medallion Architecture** to extract, transform, and load global economic indicators from the World Bank API.

------------------------------------------------------------------------

## ✨ Key Features

-   **🏗️ Medallion Architecture:** Decoupled data layers (`Bronze` ➔ `Silver` ➔ `Gold`) ensuring data lineage and independent execution.
-   **⚙️ Config-Driven Execution:** The entire pipeline logic (indicators, countries, dates, layers) is governed by a single `config.yaml`. Zero code changes required for scaling.
-   **🧠 Smart I/O Engine:** Dynamically detects if a layer should be saved as a single `versioned_file` or a partitioned `dataset` via Apache Arrow.
-   **⚡ Parallel Processing:** Asynchronous API extraction powered by `furrr` + `future` to bypass pagination bottlenecks.
-   **🛡️ Idempotent & Fault-Tolerant:** Automatically recovers missing in-memory data by reading the latest state from disk. Handles API rate limits with polite retries (`httr::RETRY`).
-   **📊 Production Logging:** Dual-stream logging (Console + `.log` files) tracking data loss, execution time, and exact rows processed.

------------------------------------------------------------------------

## 🗺️ Data Flow & Architecture

```         
📡 World Bank API  ➔  🟤 Bronze (Raw)  ➔  ⚪ Silver (Clean)  ➔  🟡 Gold (Analytics)
```

| Layer | Storage Strategy | Description |
|:---|:---|:---|
| **🟤 Bronze** | `versioned_file` | Raw API JSON responses flattened and preserved as-is with a timestamped filename. |
| **⚪ Silver** | `partitioned_dataset` | Cleaned data, standardized ISO codes, semantically mapped indicators, and partitioned by year. |
| **🟡 Gold** | `partitioned_dataset` | Final analytics tables: Indicators are pivoted into columns, ready for BI dashboards. |

------------------------------------------------------------------------

## 📂 Project Structure

``` text
.
├── config/
│   └── config.yaml              # ⚙️ Master Configuration (API limits, Storage rules, Semantic Mappings)
├── data/                        # 🗄️ Medallion Data Lake (Gitignored for data security)
│   ├── bronze/                  # 🥉 Bronze Layer: Raw API JSON snapshots & historical landing
│   ├── silver/                  # 🥈 Silver Layer: Cleansed, typed, and standardized records
│   └── gold/                    # 🥇 Gold Layer: Business-ready, pivoted panel data for BI/ML
├── docs/                        # 📖 Auto-Generated Documentation
│   └── data_dictionary.md       # 📚 Dynamic Data Dictionary (Compiled from config.yaml)
├── logs/                        # 📜 Telemetry & Audit Logs (Timestamped execution traces)
├── pipelines/
│   └── pipeline.R               # 🕸️ Orchestration Engine (Binds Extract, Transform & Load layers)
├── R/                           # 🧠 Core Source Code Modules
│   ├── config.R                 # 🧩 Configuration Parser & Dependency Validator
│   ├── extract.R                # 🌐 Robust API Extractor (Parallel execution & intelligent batching)
│   ├── transform.R              # 💎 Data Transformation Engine (dplyr/tidyr data wrangling)
│   ├── load.R                   # 📦 Smart I/O Loader (Apache Arrow Parquet persistence)
│   ├── logging.R                # 📡 Custom Logger (Dual-mode console/file & performance metrics)
│   ├── utils.R                  # 🛠️ Helper Utilities (URL builders, date handlers & safe parsing)
│   └── generate_dictionary.R    # ✨ Automated Dictionary Generator (YAML to Markdown compiler)
├── renv.lock                    # 🔒 Reproducible R Environment (Strict dependency lockfile)
├── run_pipeline.R               # ▶️ Master Entry Point (The trigger script to execute the pipeline)
└── README.md                    # 🗺️ Project Overview & Quick Start Instructions
```

------------------------------------------------------------------------

## 🛠️ Configuration Strategy

The pipeline is completely decoupled from the data scope. You can add new countries, change the date range, or add new economic indicators just by editing the `config.yaml`.

**Example:** Adding a new indicator is as simple as updating the YAML mapping:

``` yaml
# 💰 Economic indicators
    gdp_per_capita:
      code: NY.GDP.PCAP.PP.KD
      description: "GDP per capita, PPP (constant 2021 international $)"
      unit: "USD"
      category: "economy"
```

------------------------------------------------------------------------

## ▶️ Getting Started

### 1. Prerequisites

-   R (version 4.1.0 or higher recommended)
-   Git

### 2. Setup Environment

Clone the repository and restore the package environment using `renv`:

``` bash
git clone https://github.com/your-username/worldbank-etl.git
cd worldbank-etl
```

``` r
# Inside your R console / RStudio
install.packages("renv")
renv::restore()
```

### 3. Run the Pipeline

Execute the main entry point to trigger the end-to-end process:

``` r
source("run_pipeline.R")
```

------------------------------------------------------------------------

## 📝 Execution Logs (Sample)

The pipeline provides rich, real-time feedback on data movement, layer transitions, and storage strategies:

``` plaintext
2026-05-05 20:59:41 [INFO ] ==================================================
2026-05-05 20:59:41 [INFO ] 🚀 STARTING PIPELINE: WORLDBANK-DATA-PIPELINE
2026-05-05 20:59:41 [INFO ] 🆔 RUN ID: run_20260505_205941
2026-05-05 20:59:41 [INFO ] ==================================================
2026-05-05 20:59:41 [INFO ] 🥉 Executing Layer: Bronze
2026-05-05 20:59:41 [INFO ]   📥 Extraction: Country Metadata
2026-05-05 20:59:41 [INFO ]     🌍 Fetching master list from World Bank API...
2026-05-05 20:59:44 [INFO ]     🧩 Consolidated total of 296 metadata records.
2026-05-05 20:59:44 [INFO ]     ✅ Successfully extracted metadata for 296 countries.
2026-05-05 20:59:44 [INFO ]     ⏱️ Task 'Extraction' completed in 3.39s.
2026-05-05 20:59:44 [INFO ]   💾 Save: Country Metadata Bronze
2026-05-05 20:59:44 [INFO ]     📊 Processed 296 rows for Country Metadata Bronze.
2026-05-05 20:59:44 [INFO ]     ⏱️ Task 'Save Country Metadata Bronze' completed in 0.05s.
```

------------------------------------------------------------------------

## 💻 Technology Stack & Architecture

| 🧩 Category | 📦 Primary Packages | 🎯 Core Purpose |
|:---|:---|:---|
| **Data Wrangling & Functional** | `dplyr`, `tidyr`, `purrr` | High-performance data transformation, complex pivoting (Bronze ➡️ Gold), and functional iteration. |
| **I/O & Big Data Storage** | `arrow`, `yaml`, `glue` | Blazing-fast Apache Arrow Parquet serialization, dynamic configuration parsing, and string interpolation. |
| **Network & API Extraction** | `httr`, `jsonlite` | Robust HTTP request handling, pagination logic, and seamless JSON-to-dataframe flattening. |
| **Concurrency & Parallelism** | `future`, `furrr` | Asynchronous multisession execution to bypass API bottlenecks and slash extraction times by up to 80%. |
| **Telemetry & Reporting** | `logger`, `knitr` | Enterprise-grade execution logging (console/file) and dynamic Markdown rendering for autonomous documentation. |

------------------------------------------------------------------------

::: {align="center"}
Developed by **Yeison** · Data Engineer · Scaling insights from raw API JSONs to Gold-standard analytics tables.

⭐ If you find this repository useful for your R-based Data Engineering projects, please consider giving it a star!
:::
