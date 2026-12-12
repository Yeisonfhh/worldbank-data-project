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
# 📍 Resolve project root
# -----------------------------------------
project_root <- tryCatch({
  source_file <- tryCatch(sys.frame(1)$ofile, error = function(e) NULL)
  file_arg <- grep("^--file=", commandArgs(trailingOnly = FALSE), value = TRUE)
  if (!is.null(source_file)) {
    normalizePath(dirname(source_file), winslash = "/")
  } else if (length(file_arg) > 0) {
    normalizePath(dirname(sub("^--file=", "", file_arg[[1]])), winslash = "/")
  } else {
    normalizePath(getwd(), winslash = "/")
  }
}, error = function(e) normalizePath(getwd(), winslash = "/"))
setwd(project_root)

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
args <- commandArgs(trailingOnly = TRUE)
layer_arg <- grep("^--layers=", args, value = TRUE)
layers <- if (length(layer_arg) > 0) {
  strsplit(sub("^--layers=", "", layer_arg[[1]]), ",", fixed = TRUE)[[1]]
} else {
  NULL
}

config_arg <- grep("^--config=", args, value = TRUE)
config_path <- if (length(config_arg) > 0) {
  sub("^--config=", "", config_arg[[1]])
} else {
  "config/config.yaml"
}

run_pipeline(config_path = config_path, layers = layers)
