# 🌍 World Bank Data ETL Pipeline (R)

![R Version](https://img.shields.io/badge/R-4.5.3-blue) ![Architecture](https://img.shields.io/badge/Architecture-Medallion-gold)

A robust, config-driven ETL pipeline built in R, implementing a **Medallion Architecture** to extract, transform, and load global economic indicators from the World Bank API.

------------------------------------------------------------------------

## ✨ Key Features

-   **🏗️ Medallion Architecture:** Decoupled data layers (`Bronze` ➔ `Silver` ➔ `Gold`) ensuring data lineage and independent execution.
-   **⚙️ Config-Driven Execution:** Data scope, indicator mappings, storage, and execution settings are governed by `config.yaml`; adding a new source or unsupported behavior may require code changes.
-   **🧠 Smart I/O Engine:** Dynamically detects if a layer should be saved as a single `versioned_file` or a partitioned `dataset` via Apache Arrow.
-   **⚡ Parallel Processing:** Asynchronous API extraction powered by `furrr` + `future` to bypass pagination bottlenecks.
-   **🛡️ Recoverable execution:** Silver and Gold reuse successful outputs only when configuration and runtime-code fingerprints match. Legacy manifests remain readable with a warning because they lack code provenance.
-   **📊 Operational Logging:** Consistent console/file layouts with stage correlation, millisecond timestamps, configurable severities, visual markers, and bounded log retention.
-   **🧾 Run manifests:** Record configuration fingerprints, software versions, stage state, durations, and output locations.
-   **📚 Auto-Documentation:** Automatically generates a dynamic Markdown data dictionary based on the active configuration upon successful pipeline execution.

------------------------------------------------------------------------

## 🗺️ Data Flow & Architecture

``` mermaid
graph LR
    API[📡 World Bank API] -->|Extract JSON| B[(🟤 Bronze)]
    B -->|Clean & Type| S[(⚪ Silver)]
    S -->|Pivot & Agg| G[(🟡 Gold)]

    style B fill:#cd7f32,stroke:#333,stroke-width:2px,color:#fff
    style S fill:#c0c0c0,stroke:#333,stroke-width:2px,color:#000
    style G fill:#ffd700,stroke:#333,stroke-width:2px,color:#000
```

| Layer | Storage Strategy | Description |
|------------------------|------------------------|------------------------|
| 🟤 Bronze | `versioned_file` | API records parsed from JSON and stored with extraction metadata in a timestamped Parquet file. The original response body is not retained. |
| ⚪ Silver | `partitioned_dataset` | Cleaned data, standardized ISO codes, and semantically mapped indicators. Physical partitioning is optional and controlled by `storage.partitioning`. |
| 🟡 Gold | `partitioned_dataset` | Final analytics tables: Indicators are pivoted into columns, ready for BI dashboards. |

**Example Gold Output (Pivoted for BI):**

| country_code | year | gdp_per_capita | inflation_rate |
|--------------|------|----------------|----------------|
| COL          | 2021 | 6104.58        | 3.49           |
| PER          | 2021 | 6692.31        | 3.97           |

------------------------------------------------------------------------

## 📂 Project Structure

```         
.
├── config/
│   └── config.yaml              # ⚙️ Master Configuration (API limits, Storage rules, Semantic Mappings)
├── data/                        # 🗄️ Medallion Data Lake (exclude from Docker context; migrate existing tracked files)
│   ├── bronze/                  # 🥉 Bronze Layer: Parsed API records with extraction metadata (not raw JSON bodies)
│   ├── silver/                  # 🥈 Silver Layer: Cleansed, typed, and standardized records
│   └── gold/                    # 🥇 Gold Layer: Business-ready, pivoted panel data for BI/ML
├── docs/                        # 📖 Auto-Generated Documentation
│   └── data_dictionary.md       # 📚 Dynamic Data Dictionary (Compiled from config.yaml)
├── logs/                        # 📜 Telemetry & Audit Logs (Timestamped execution traces)
├── pipelines/
│   └── pipeline.R               # 🕸️ Orchestration Engine (Binds Extract, Transform & Load layers)
├── R/                           # 🧠 Core Source Code Modules
│   ├── config.R                 # 🧩 Configuration Parser & Dependency Validator
│   ├── worldbank_client.R       # 🌐 HTTP client, response parsing, and pagination
│   ├── extract.R                # 📥 Scope selection, batching, and parallel orchestration
│   ├── transform_indicators.R   # 💎 Indicator standardization and Gold pivot
│   ├── transform_metadata.R     # 🗺️ Country dimension transformations
│   ├── load.R                   # 📦 Smart I/O Loader (Apache Arrow Parquet persistence)
│   ├── logging.R                # 📡 Custom Logger (Dual-mode console/file & performance metrics)
│   ├── utils.R                  # 🛠️ Helper Utilities (URL builders, date handlers & safe parsing)
│   ├── quality.R                # 📊 Quality metrics
│   ├── run_manifest.R           # 🧾 Run manifests and recovery metadata
│   └── generate_dictionary.R    # ✨ Automated Dictionary Generator (YAML to Markdown compiler)
├── tests/testthat/              # 🧪 Unit tests using local fixtures
├── .github/workflows/ci.yml     # ✅ Windows CI test job
├── docker/Dockerfile            # 🐳 Container definition
├── renv.lock                    # 🔒 Reproducible R Environment (Strict dependency lockfile)
├── run_pipeline.R               # ▶️ Master Entry Point (The trigger script to execute the pipeline)
├── run_project.bat              # ▶️ Windows command-line launcher
└── README.md                    # 🗺️ Project Overview & Quick Start Instructions
```

------------------------------------------------------------------------

## 🛠️ Configuration Strategy

For supported World Bank indicators, you can change countries, date ranges, and indicator mappings in `config.yaml` without changing transformation code.

The extractor currently constructs its World Bank endpoints and pagination parameter in code, and layer execution order remains Bronze → Silver → Gold. `features.auto_retry_failed_chunks` controls whether transient gateway failures trigger smaller country batches. Caching, schema evolution, and range checks are not implemented yet; enabling range checks is rejected during configuration validation.

Versioned filenames use the source, dataset, and run ID once. The run ID already contains the run timestamp and a unique suffix, avoiding duplicate timestamps; for example: `wdi_country_metadata_run_20261212_113150_3ad823fc66c2.parquet`.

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

-   R 4.5.3 (version recorded in `renv.lock` and used by the container)
-   Git

### 2. Setup Environment

Clone the repository and restore the package environment using `renv`:

``` bash
git clone https://github.com/your-username/worldbank-data-project.git
cd worldbank-data-project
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

From the command line, the pipeline can run all configured layers or one or more independent layers:

``` bash
Rscript run_pipeline.R
Rscript run_pipeline.R --layers=silver
Rscript run_pipeline.R --layers=gold
Rscript run_pipeline.R --layers=bronze,silver,gold --config=config/config.yaml
```

Silver and Gold can recover their inputs from the latest successful manifest with matching configuration and code fingerprints. A changed config or processing code requires a new compatible upstream run; legacy manifests without code fingerprints are accepted with a warning. Bronze remains a separate extraction stage and is not executed when Silver or Gold are selected alone.

### Run the container with persistent outputs (PowerShell)

Mount host directories so datasets, logs, and manifests survive container removal. This example uses a separate `output/` directory and does not overwrite the repository's existing `data/` files:

``` powershell
New-Item -ItemType Directory -Force .\output\data, .\output\logs, .\output\manifests
docker build --tag worldbank-data-pipeline .
docker run --rm `
  --mount "type=bind,source=$((Get-Location).Path)\output\data,target=/app/data" `
  --mount "type=bind,source=$((Get-Location).Path)\output\logs,target=/app/logs" `
  --mount "type=bind,source=$((Get-Location).Path)\output\manifests,target=/app/manifests" `
  worldbank-data-pipeline
```

### Tests

The test suite uses local fixtures and temporary directories; it does not call the World Bank API:

``` bash
Rscript tests/testthat.R
```

------------------------------------------------------------------------

## 📝 Execution Logs

Emoji meanings are kept consistent so each marker identifies an event type, not decoration:

| Markers | Meaning |
|---|---|
| 🚀 / ▶️ | Pipeline start / processing stage start |
| ⚙️ / 🛠️ / 📄 | Configuration / settings / file or manifest |
| 🔍 / 🔗 | Validation / dependency or semantic mapping |
| 📥 / 🌐 / 📡 | Extraction / external source / API request |
| 📍 / ♻️ | Country scope / reuse of existing data |
| 🔄 / 🔀 / 🧹 / 🧮 | Transformation / pivot / cleaning / aggregation |
| 💾 / 📂 / 📦 | Save / load / storage target |
| 📊 / 📐 / ⏱️ | Counts / dimensions / elapsed time |
| ✂️ / 📋 / ⚡ / 🚶 / ⏳ | Chunking / configured batch size / parallel / sequential / in progress |
| 🏷️ / ↕️ | Metadata dimension / sorting |
| ✅ / ⚠️ / ❌ | Success / warning / failure |

Console and file logs share the same visual hierarchy, with stage labels and indented operation details:

```         
2026-12-12 20:59:41.000-0500 [INFO ] [CONFIGURATION] ⚙️ Loading configuration: config/config.yaml
2026-12-12 20:59:41.000-0500 [INFO ] [CONFIGURATION]   📄 Reading YAML configuration...
2026-12-12 20:59:41.000-0500 [INFO ] [CONFIGURATION] 🚀 Starting WORLDBANK-DATA-PIPELINE | run_id=run_20261212_205941 | layers=bronze, silver, gold
2026-12-12 20:59:41.000-0500 [INFO ] [BRONZE] ▶️ Starting layer
2026-12-12 20:59:44.000-0500 [INFO ] [BRONZE]   📥 Extraction: Country Metadata
2026-12-12 20:59:44.000-0500 [INFO ] [BRONZE]     🌐 Fetching country master list from World Bank API...
2026-12-12 20:59:44.000-0500 [INFO ] [BRONZE]     ✅ Successfully extracted metadata for 296 countries.
2026-12-12 20:59:44.000-0500 [INFO ] [BRONZE]     ⏱️ Task 'Extraction' completed in 3.39s.
2026-12-12 20:59:44.000-0500 [INFO ] [BRONZE]   💾 Save: Country Metadata
2026-12-12 20:59:44.000-0500 [INFO ] [BRONZE]     📊 Processed 296 rows for Country Metadata.
2026-12-12 20:59:45.000-0500 [INFO ] [BRONZE]   ⏱️ Completed in 10.86s.
```

------------------------------------------------------------------------

## 💻 Technology Stack & Architecture

| 🧩 Category | 📦 Primary Packages | 🎯 Core Purpose |
|------------------------|------------------------|------------------------|
| Data Wrangling & Functional | `dplyr`, `tidyr`, `purrr` | High-performance data transformation, complex pivoting (Bronze ➡️ Gold), and functional iteration. |
| I/O & Big Data Storage | `arrow`, `yaml`, `glue` | Blazing-fast Apache Arrow Parquet serialization, dynamic configuration parsing, and string interpolation. |
| Network & API Extraction | `httr`, `jsonlite` | Robust HTTP request handling, pagination logic, and seamless JSON-to-dataframe flattening. |
| Concurrency & Parallelism | `future`, `furrr` | Optional asynchronous multisession extraction. Parallelism should be benchmarked before production use. |
| Telemetry & Reporting | `logger`, `knitr` | Enterprise-grade execution logging (console/file) and dynamic Markdown rendering for autonomous documentation. |

------------------------------------------------------------------------

## 🚧 Production-readiness gaps

-   [ ] Add end-to-end integration tests for a complete Bronze → Silver → Gold run using mocked HTTP responses.
-   [ ] Add key-based data contracts and persist rejected records for review.
-   [ ] Exercise container builds and the GitHub Actions workflow in the target deployment environment.
-   [ ] Define operational alerting, retention, backup, and recovery procedures for manifests and datasets.

------------------------------------------------------------------------

## 🤝 Contributing

Contributions are what make the open-source community such an amazing place to learn, inspire, and create. Any contributions you make are greatly appreciated.

1.  Fork the Project
2.  Create your Feature Branch (`git checkout -b feature/AmazingFeature`)
3.  Commit your Changes (`git commit -m 'feat: Add some AmazingFeature'`)
4.  Push to the Branch (`git push origin feature/AmazingFeature`)
5.  Open a Pull Request

------------------------------------------------------------------------

## 📜 License

No license file is currently included, so the repository does not yet declare a distribution license.

------------------------------------------------------------------------

**Developed by Yeison** · Data Engineer *Scaling insights from raw API JSONs to Gold-standard analytics tables.*

⭐ If you find this repository useful, please consider giving it a star!
