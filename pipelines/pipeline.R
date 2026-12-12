# Main pipeline orchestrator
suppressPackageStartupMessages({
  library(logger)
  library(stringr)

  source("R/config.R")
  source("R/logging.R")
  source("R/utils.R")
  source("R/worldbank_client.R")
  source("R/extract.R")
  source("R/transform_indicators.R")
  source("R/transform_metadata.R")
  source("R/load.R")
  source("R/quality.R")
  source("R/run_manifest.R")
  source("R/generate_dictionary.R")
})

resolve_selected_layers <- function(config, layers = NULL) {
  available <- c("bronze", "silver", "gold")
  if (is.null(layers)) {
    selected <- Filter(function(layer) isTRUE(config$layers[[layer]]$enabled), available)
  } else {
    requested <- unique(tolower(trimws(layers)))
    if (length(requested) == 0L || any(!nzchar(requested))) {
      stop("At least one non-empty layer must be selected.")
    }

    invalid <- setdiff(requested, available)
    if (length(invalid) > 0) {
      stop(paste("Invalid layers:", paste(invalid, collapse = ", ")))
    }

    disabled <- requested[!vapply(requested, function(layer) {
      isTRUE(config$layers[[layer]]$enabled)
    }, logical(1))]
    if (length(disabled) > 0) {
      stop(paste("Selected layers are disabled in configuration:", paste(disabled, collapse = ", ")))
    }
    selected <- requested
  }

  if (length(selected) == 0L) {
    stop("No enabled layers were selected.")
  }

  available[available %in% selected]
}

run_pipeline <- function(config_path = "config/config.yaml", layers = NULL) {
  raw_config <- yaml::read_yaml(config_path)
  init_logger(raw_config)

  set_log_context(stage = "configuration")
  config <- load_config(config_path)
  selected_layers <- resolve_selected_layers(config, layers)

  start_time <- Sys.time()
  manifest <- create_run_manifest(config, config_path, selected_layers)
  on.exit(release_run_lock(manifest), add = TRUE)

  log_info(
    "🚀 Starting {toupper(config$project$name)} | run_id={config$runtime$run_id} | layers={paste(selected_layers, collapse = ', ')}"
  )

  active_stage <- "configuration"
  tryCatch({
    raw_indicators <- NULL
    raw_metadata <- NULL
    clean_indicators <- NULL
    clean_metadata <- NULL

    if ("bronze" %in% selected_layers) {
      active_stage <- "bronze"
      set_log_context(stage = "bronze")
      manifest <- start_manifest_stage(manifest, "bronze")
      layer_start_time <- Sys.time()
      log_step_start("Starting layer", indent = 0)

      if (isTRUE(config$scope$metadata$enabled)) {
        raw_metadata <- extract_metadata(config)
        if (nrow(raw_metadata) == 0) {
          stop("Bronze metadata extraction returned no rows.")
        }
        bronze_metadata_path <- save_layer(
          raw_metadata,
          config,
          "bronze",
          dataset_name = config$storage$datasets$metadata
        )
        manifest <- record_manifest_output(
          manifest, "bronze", config$storage$datasets$metadata,
          bronze_metadata_path, nrow(raw_metadata)
        )
      }

      raw_indicators <- extract_data(config, country_metadata = raw_metadata)
      if (nrow(raw_indicators) == 0) {
        stop("Bronze indicator extraction returned no rows.")
      }
      bronze_indicators_path <- save_layer(
        raw_indicators,
        config,
        "bronze",
        dataset_name = config$storage$datasets$indicators
      )
      manifest <- record_manifest_output(
        manifest, "bronze", config$storage$datasets$indicators,
        bronze_indicators_path, nrow(raw_indicators)
      )
      manifest <- complete_manifest_stage(manifest, "bronze", list(
        extracted_rows = as.integer(nrow(raw_indicators)),
        metadata_rows = if (is.null(raw_metadata)) 0L else as.integer(nrow(raw_metadata))
      ))
      log_execution_time(layer_start_time, context = "Layer", indent = 1)
    }

    if ("silver" %in% selected_layers) {
      active_stage <- "silver"
      set_log_context(stage = "silver")
      manifest <- start_manifest_stage(manifest, "silver")
      layer_start_time <- Sys.time()
      log_step_start("Starting layer", indent = 0)

      if (is.null(raw_indicators)) {
        raw_indicators <- load_latest_layer(
          config, "bronze", dataset_name = config$storage$datasets$indicators
        )
      }
      if (nrow(raw_indicators) == 0) {
        stop("Cannot transform indicators: Bronze input is empty.")
      }

      clean_indicators <- transform_data(raw_indicators, config)
      quality_metrics <- get_quality_metrics(clean_indicators)
      silver_indicators_path <- save_layer(
        clean_indicators,
        config,
        "silver",
        dataset_name = config$storage$datasets$indicators
      )
      manifest <- record_manifest_output(
        manifest, "silver", config$storage$datasets$indicators,
        silver_indicators_path, nrow(clean_indicators)
      )

      if (isTRUE(config$scope$metadata$enabled)) {
        if (is.null(raw_metadata)) {
          raw_metadata <- load_latest_layer(
            config, "bronze", dataset_name = config$storage$datasets$metadata
          )
        }
        clean_metadata <- clean_country_metadata(raw_metadata)
        silver_metadata_path <- save_layer(
          clean_metadata,
          config,
          "silver",
          dataset_name = config$storage$datasets$metadata
        )
        manifest <- record_manifest_output(
          manifest, "silver", config$storage$datasets$metadata,
          silver_metadata_path, nrow(clean_metadata)
        )
      }

      manifest <- complete_manifest_stage(manifest, "silver", quality_metrics)
      suppressWarnings(rm(raw_indicators, raw_metadata))
      gc()
      log_execution_time(layer_start_time, context = "Layer", indent = 1)
    }

    if ("gold" %in% selected_layers) {
      active_stage <- "gold"
      set_log_context(stage = "gold")
      manifest <- start_manifest_stage(manifest, "gold")
      layer_start_time <- Sys.time()
      log_step_start("Starting layer", indent = 0)

      if (is.null(clean_indicators)) {
        clean_indicators <- load_latest_layer(
          config, "silver", dataset_name = config$storage$datasets$indicators
        )
      }
      if (nrow(clean_indicators) == 0) {
        stop("Cannot build indicators: Silver input is empty.")
      }

      gold_indicators <- build_gold(clean_indicators)
      gold_indicators_path <- save_layer(
        gold_indicators,
        config,
        "gold",
        dataset_name = config$storage$datasets$indicators
      )
      manifest <- record_manifest_output(
        manifest, "gold", config$storage$datasets$indicators,
        gold_indicators_path, nrow(gold_indicators)
      )

      if (isTRUE(config$scope$metadata$enabled)) {
        if (is.null(clean_metadata)) {
          clean_metadata <- load_latest_layer(
            config, "silver", dataset_name = config$storage$datasets$metadata
          )
        }
        gold_metadata <- build_gold_metadata(clean_metadata)
        gold_metadata_path <- save_layer(
          gold_metadata,
          config,
          "gold",
          dataset_name = config$storage$datasets$metadata
        )
        manifest <- record_manifest_output(
          manifest, "gold", config$storage$datasets$metadata,
          gold_metadata_path, nrow(gold_metadata)
        )
      }

      manifest <- complete_manifest_stage(manifest, "gold", list(
        transformed_rows = as.integer(nrow(clean_indicators)),
        gold_rows = as.integer(nrow(gold_indicators))
      ))
      suppressWarnings(rm(clean_indicators, clean_metadata))
      gc()
      log_execution_time(layer_start_time, context = "Layer", indent = 1)
    }

    set_log_context(stage = "documentation")
    generate_data_dictionary(
      config_path = config_path,
      output_path = "docs/data_dictionary.md"
    )
    set_log_context(stage = "completed")
    manifest <- finish_run_manifest(manifest, "success")
    log_execution_time(start_time, context = "Total Pipeline", indent = 0)
    log_info("✅ Pipeline completed successfully.")
    log_info("📄 Run manifest: {attr(manifest, 'path')}")

    invisible(manifest)

  }, error = function(error) {
    set_log_context(stage = active_stage)
    manifest <- fail_manifest_stage(manifest, active_stage, error$message)
    log_error("❌ Pipeline failed: {error$message}")
    stop(error)
  })
}
