# =========================================
# 🚀 RUN PIPELINE (ENTRY POINT)
# =========================================
# Responsibilities:
# - Ensure a clean execution environment
# - Load the main pipeline orchestrator
# - Trigger pipeline execution
# - Generate dynamic documentation
# =========================================

# -----------------------------------------
# 🧹 Clean Environment
# -----------------------------------------
# Remove all objects from the workspace to avoid contamination
# from previous executions (important in interactive sessions)
rm(list = ls())

# -----------------------------------------
# 📦 Load Pipeline Orchestrator
# -----------------------------------------
# Suprimimos el ruido de carga. La inteligencia del Logger
# y el "Bootstrapping" ahora viven 100% dentro de este archivo.
suppressPackageStartupMessages({
  source("pipelines/pipeline.R")
})

# -----------------------------------------
# ▶️ Execute Pipeline
# -----------------------------------------
# Trigger the end-to-end execution.
run_pipeline(config_path = "config/config.yaml")
