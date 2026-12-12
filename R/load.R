# =========================================
# 💾 LOAD MODULE (ROBUST & LOGGED)
# =========================================
# Responsibilities:
# - Save raw data (Bronze) as versioned files
# - Save clean/aggregated data (Silver/Gold) as partitioned datasets
# - Respect config-driven layer rules and formats
# - Safely read the latest version of any layer
# - Catch and log disk I/O errors safely
# =========================================

library(arrow)
library(dplyr)
library(glue)
library(stringr) # 💡 ADDED: Para la limpieza de etiquetas en los logs

recover_directory_backup <- function(target_path) {
  parent <- dirname(target_path)
  backup_prefix <- paste0(".", basename(target_path), ".backup-")
  backups <- list.files(parent, all.files = TRUE, full.names = TRUE)
  backups <- backups[startsWith(basename(backups), backup_prefix)]
  if (!dir.exists(target_path) && length(backups) > 0L) {
    latest_backup <- backups[which.max(file.info(backups)$mtime)]
    if (!file.rename(latest_backup, target_path)) {
      stop(glue("Could not recover previous dataset backup: {latest_backup}"), call. = FALSE)
    }
    backups <- setdiff(backups, latest_backup)
  }
  if (length(backups) > 0L) unlink(backups, recursive = TRUE)
  invisible(target_path)
}

atomic_replace_directory <- function(staging_path, target_path) {
  staging_path <- sub("[/\\\\]+$", "", staging_path)
  target_path <- sub("[/\\\\]+$", "", target_path)
  parent <- dirname(target_path)
  dir.create(parent, recursive = TRUE, showWarnings = FALSE)
  recover_directory_backup(target_path)

  backup_path <- tempfile(
    pattern = paste0(".", basename(target_path), ".backup-"),
    tmpdir = parent
  )

  if (dir.exists(target_path)) {
    if (!file.rename(target_path, backup_path)) {
      stop(glue("Could not create backup of directory: {target_path}"))
    }
  }

  if (!file.rename(staging_path, target_path)) {
    if (dir.exists(backup_path)) file.rename(backup_path, target_path)
    stop(glue("Could not promote staged directory: {staging_path}"))
  }

  if (dir.exists(backup_path)) unlink(backup_path, recursive = TRUE)
  invisible(target_path)
}

atomic_write_parquet <- function(df, target_path) {
  if (file.exists(target_path)) {
    stop(glue("Refusing to overwrite versioned file: {target_path}"))
  }
  temp_path <- tempfile(
    pattern = paste0(".", basename(target_path), ".staging-"),
    tmpdir = dirname(target_path)
  )
  on.exit(if (file.exists(temp_path)) unlink(temp_path), add = TRUE)
  arrow::write_parquet(df, temp_path)
  if (!file.rename(temp_path, target_path)) {
    stop(glue("Could not promote staged file: {target_path}"))
  }
  invisible(target_path)
}

atomic_write_csv <- function(df, target_path) {
  if (file.exists(target_path)) {
    stop(glue("Refusing to overwrite versioned file: {target_path}"))
  }
  temp_path <- tempfile(
    pattern = paste0(".", basename(target_path), ".staging-"),
    tmpdir = dirname(target_path)
  )
  on.exit(if (file.exists(temp_path)) unlink(temp_path), add = TRUE)
  utils::write.csv(df, temp_path, row.names = FALSE)
  if (!file.rename(temp_path, target_path)) {
    stop(glue("Could not promote staged file: {target_path}"))
  }
  invisible(target_path)
}

acquire_dataset_lock <- function(target_path) {
  lock_path <- paste0(target_path, ".lock")
  if (!dir.create(lock_path, showWarnings = FALSE)) {
    owner_path <- file.path(lock_path, "owner.json")
    owner <- if (file.exists(owner_path)) {
      tryCatch(jsonlite::read_json(owner_path, simplifyVector = TRUE), error = function(e) NULL)
    } else {
      NULL
    }

    if (is.null(owner) || !identical(owner$host, Sys.info()[["nodename"]])) {
      stop(glue("Dataset is locked by another or unknown writer: {target_path}"), call. = FALSE)
    }

    process_handle <- tryCatch(ps::ps_handle(as.integer(owner$pid)), error = function(e) NULL)
    owner_is_alive <- !is.null(process_handle) &&
      isTRUE(tryCatch(ps::ps_is_running(process_handle), error = function(e) FALSE))
    if (owner_is_alive && !is.null(owner$process_started_at_epoch)) {
      started_at <- tryCatch(as.numeric(ps::ps_create_time(process_handle)), error = function(e) NA_real_)
      owner_is_alive <- is.finite(started_at) &&
        abs(started_at - as.numeric(owner$process_started_at_epoch)) < 1
    }

    if (owner_is_alive) {
      stop(glue("Dataset is locked by another or unknown writer: {target_path}"), call. = FALSE)
    }
    unlink(lock_path, recursive = TRUE)
    if (!dir.create(lock_path, showWarnings = FALSE)) {
      stop(glue("Could not acquire dataset lock: {target_path}"), call. = FALSE)
    }
  }

  owner <- list(
    host = Sys.info()[["nodename"]],
    pid = as.integer(Sys.getpid()),
    process_started_at_epoch = as.numeric(ps::ps_create_time(ps::ps_handle(Sys.getpid()))),
    acquired_at = format(Sys.time(), "%Y-%m-%dT%H:%M:%OS6")
  )
  tryCatch(
    jsonlite::write_json(owner, file.path(lock_path, "owner.json"), auto_unbox = TRUE),
    error = function(e) {
      unlink(lock_path, recursive = TRUE)
      stop(glue("Could not write dataset lock metadata: {e$message}"), call. = FALSE)
    }
  )
  lock_path
}

release_dataset_lock <- function(lock_path) {
  if (dir.exists(lock_path)) unlink(lock_path, recursive = TRUE)
  invisible(NULL)
}

# -----------------------------------------
# 🏷️ Helper: Generate Clean Tags
# -----------------------------------------
# Include the source layer only when it differs from the active pipeline stage.
build_clean_tag <- function(entity, layer_name) {
  source_layer <- if (tolower(layer_name) == get_log_context_value("stage")) {
    character()
  } else {
    layer_name
  }
  raw_tag <- paste(c(entity, source_layer), collapse = " ")
  clean_tag <- str_to_title(gsub("_", " ", raw_tag))
  clean_tag
}

# -----------------------------------------
# 📦 Save as a single versioned file
# -----------------------------------------
save_versioned_file <- function(df, config, layer_name, entity, source_name = "wdi", indent = 2) {
  
  path <- build_storage_path(config, layer_name, entity)
  dir.create(path, recursive = TRUE, showWarnings = FALSE)
  
  file_name <- build_file_name(
    config = config,
    layer_name = layer_name,
    entity = entity,
    source_name = source_name,
    ext = config$storage$format
  )
  
  run_id <- config$runtime$run_id %||% NULL
  convention <- config$storage$naming$convention %||% "{source}_{entity}_{run_id}"
  if (!is.null(run_id) && !grepl("{run_id}", convention, fixed = TRUE)) {
    extension <- paste0(".", config$storage$format)
    stem <- substr(file_name, 1, nchar(file_name) - nchar(extension))
    file_name <- paste0(stem, "_", run_id, extension)
  }
  full_path <- file.path(path, file_name)
  clean_tag <- build_clean_tag(entity, layer_name)
  
  tryCatch({
    if (config$storage$format == "parquet") {
      atomic_write_parquet(df, full_path)
    } else {
      atomic_write_csv(df, full_path)
    }
    
    log_debug("{get_indent(indent)}✅ Saved versioned file: {full_path}")
    log_rows_extracted(nrow(df), context = clean_tag, indent = indent)
    
  }, error = function(e) {
    log_step_error(paste("Saving", clean_tag), e$message, indent = indent)
    stop(glue("❌ Failed to write versioned file at {full_path}: {e$message}"))
  })

  invisible(full_path)
}

# -----------------------------------------
# 🗂️ Save as partitioned dataset
# -----------------------------------------
save_partitioned_dataset <- function(df, config, layer_name, entity, indent = 2) {
  
  path <- build_storage_path(config, layer_name, entity)
  path <- sub("[/\\\\]+$", "", path)
  
  layer <- get_layer_config(config, layer_name)
  if (!identical(layer$mode, "overwrite")) {
    stop(
      glue("Partitioned datasets currently support only mode='overwrite'; got '{layer$mode}'."),
      call. = FALSE
    )
  }
  clean_tag <- build_clean_tag(entity, layer_name)
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  lock_path <- acquire_dataset_lock(path)
  on.exit(release_dataset_lock(lock_path), add = TRUE)
  recover_directory_backup(path)
  staging_prefix <- paste0(".", basename(path), ".staging-")
  stale_staging <- list.files(dirname(path), all.files = TRUE, full.names = TRUE)
  stale_staging <- stale_staging[startsWith(basename(stale_staging), staging_prefix)]
  if (length(stale_staging) > 0L) unlink(stale_staging, recursive = TRUE)
  staging_path <- file.path(
    dirname(path),
    basename(tempfile(
      pattern = paste0(".", basename(path), ".staging-"),
      tmpdir = dirname(path)
    ))
  )
  dir.create(staging_path, recursive = TRUE, showWarnings = FALSE)
  on.exit(if (dir.exists(staging_path)) unlink(staging_path, recursive = TRUE), add = TRUE)
  
  tryCatch({
    arrow::write_dataset(
      df,
      path = staging_path,
      partitioning = get_partition_columns(config),
      format = config$storage$format
    )
    atomic_replace_directory(staging_path, path)
    
    log_debug("{get_indent(indent)}✅ Saved partitioned dataset: {path}")
    log_rows_extracted(nrow(df), context = clean_tag, indent = indent)
    
  }, error = function(e) {
    log_step_error(paste("Saving", clean_tag), e$message, indent = indent)
    stop(glue("❌ Failed to write partitioned dataset at {path}: {e$message}"))
  })

  invisible(path)
}

# -----------------------------------------
# 💾 Save layer based on config (MAIN SAVE)
# -----------------------------------------
save_layer <- function(df, config, layer_name, dataset_name = NULL) {
  
  layer <- get_layer_config(config, layer_name)
  
  if (is.null(layer) || !isTRUE(layer$enabled)) {
    # Usamos stringr para mostrar un nombre elegante si la capa está desactivada
    clean_layer <- str_to_title(layer_name)
    log_info("⏭️ Skipping disabled layer: {clean_layer}.")
    return(invisible(NULL))
  }
  if (NROW(df) == 0L) {
    stop(glue("Refusing to persist an empty dataset for layer '{layer_name}'."), call. = FALSE)
  }
  
  # Allow dynamic override of the entity name
  entity <- if (!is.null(dataset_name)) dataset_name else layer$entity
  clean_tag <- build_clean_tag(entity, layer_name)
  
  # Bloque nivel 1
  log_step_start(paste("Save:", clean_tag), emoji = "💾", indent = 1)
  start_time <- Sys.time()
  
  save_as <- layer$save_as %||% "partitioned_dataset"
  mode <- layer$mode %||% "unknown"
  
  log_debug("{get_indent(2)}📦 Target: {clean_tag} | Mode: {mode} | Strategy: {save_as}")
  
  if (save_as == "versioned_file") {
    output_path <- save_versioned_file(df, config, layer_name, entity, indent = 2)
  } else if (save_as == "partitioned_dataset") {
    output_path <- save_partitioned_dataset(df, config, layer_name, entity, indent = 2)
  } else {
    stop(glue("❌ Invalid save_as strategy '{save_as}' for layer: {layer_name}"))
  }
  
  # Cierre del bloque con medición de tiempo
  log_execution_time(start_time, context = paste("Save", clean_tag), indent = 2)
  
  invisible(output_path)
}

# -----------------------------------------
# 🔍 Master Load Function (DYNAMIC READ)
# -----------------------------------------
load_latest_layer <- function(config, layer_name, dataset_name = NULL) {
  
  # 1. Fetch specific layer configuration
  layer_cfg <- get_layer_config(config, layer_name)
  
  # 2. Allow dynamic override of the entity name to construct the right path
  entity <- if (!is.null(dataset_name)) dataset_name else layer_cfg$entity
  clean_tag <- build_clean_tag(entity, layer_name)
  
  # Bloque nivel 1
  log_step_start(paste("Load:", clean_tag), emoji = "📂", indent = 1)
  start_time <- Sys.time()
  
  path <- build_storage_path(config, layer_name, entity)
  path <- sub("[/\\\\]+$", "", path)
  save_as <- layer_cfg$save_as %||% "partitioned_dataset"
  manifest_data_file <- NULL
  resolved_from_manifest <- FALSE
  current_fingerprint <- attr(config, "config_fingerprint")
  current_code_fingerprint <- attr(config, "code_fingerprint") %||% compute_pipeline_fingerprint()
  legacy_manifest_warning <- FALSE

  manifest_files <- if (dir.exists("manifests")) {
    list.files("manifests", pattern = "\\.json$", full.names = TRUE)
  } else {
    character(0)
  }

  for (manifest_file in rev(sort(manifest_files))) {
    manifest <- tryCatch(jsonlite::read_json(manifest_file, simplifyVector = FALSE), error = function(e) NULL)
    if (is.null(manifest) || !identical(manifest$status, "success")) next
    if (is.null(current_fingerprint) ||
        !identical(manifest$config_fingerprint, current_fingerprint)) next
    if (!is.null(manifest$code_fingerprint) &&
        !identical(manifest$code_fingerprint, current_code_fingerprint)) next
    if (is.null(manifest$code_fingerprint) && !legacy_manifest_warning) {
      log_warn("⚠️ Using a legacy manifest without a code fingerprint; code compatibility cannot be verified.")
      legacy_manifest_warning <- TRUE
    }
    outputs <- manifest$outputs
    if (is.null(outputs) || length(outputs) == 0) next

    matched <- Filter(function(output) {
      identical(output$layer, layer_name) && identical(output$entity, entity)
    }, outputs)
    if (length(matched) == 0) next

    manifest_path <- matched[[length(matched)]]$path
    if (dir.exists(manifest_path)) {
      resolved_from_manifest <- TRUE
      log_debug("{get_indent(2)}📄 Resolved latest dataset from manifest: {manifest_path}")
      path <- manifest_path
      save_as <- "partitioned_dataset"
      break
    }
    if (file.exists(manifest_path)) {
      resolved_from_manifest <- TRUE
      log_debug("{get_indent(2)}📄 Resolved latest output from manifest: {manifest_path}")
      manifest_data_file <- manifest_path
      path <- dirname(manifest_path)
      save_as <- "versioned_file"
      break
    }
  }

  if (!resolved_from_manifest && isTRUE(config$storage$require_matching_manifest)) {
    stop(
      glue("No successful '{layer_name}' output matches the current configuration fingerprint and code fingerprint for '{entity}'."),
      call. = FALSE
    )
  }
  
  if (!dir.exists(path)) {
    stop(glue("❌ Path not found for layer: {layer_name} at: {path}"))
  }
  
  tryCatch({
    # --- SCENARIO A: Dataset Loading (Multi-file directory) ---
    if (save_as == "partitioned_dataset") {
      log_debug("{get_indent(2)}📂 Strategy: Dataset (All partitions for {clean_tag}).")
      
      ds <- arrow::open_dataset(path, format = config$storage$format)
      df_result <- dplyr::collect(ds)
      
      # --- SCENARIO B: Single File Loading (Versioned) ---
    } else if (save_as == "versioned_file") {
      latest_file <- if (!is.null(manifest_data_file)) {
        manifest_data_file
      } else {
        files <- list.files(path, full.names = TRUE, recursive = TRUE)
        if (length(files) == 0) {
          stop(glue("No files found in directory: {path}"))
        }
        files[order(file.info(files)$mtime, decreasing = TRUE)][1]
      }
      log_debug("{get_indent(2)}📂 Strategy: Latest single file -> {basename(latest_file)}")
      
      if (config$storage$format == "parquet") {
        df_result <- arrow::read_parquet(latest_file)
      } else {
        df_result <- read.csv(latest_file, stringsAsFactors = FALSE)
      }
    } else {
      stop(glue("Unknown save_as strategy: {save_as}"))
    }
    
    # Reportamos las filas extraídas limpiamente en el nivel 2
    log_rows_extracted(nrow(df_result), context = paste("Loaded", clean_tag), indent = 2)
    
    # Cierre del bloque con medición de tiempo
    log_execution_time(start_time, context = paste("Load", clean_tag), indent = 2)
    
    return(df_result)
    
  }, error = function(e) {
    log_step_error(paste("Loading", clean_tag), e$message, indent = 2)
    stop(glue("❌ Critical error loading layer '{layer_name}' for entity '{entity}': {e$message}"))
  })
}