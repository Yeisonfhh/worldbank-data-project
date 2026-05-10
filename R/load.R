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

# -----------------------------------------
# 🏷️ Helper: Generate Clean Tags
# -----------------------------------------
# Example: entity = "country_metadata", layer = "bronze" -> "Country Metadata Bronze"
build_clean_tag <- function(entity, layer_name) {
  raw_tag <- paste(entity, layer_name)
  clean_tag <- str_to_title(gsub("_", " ", raw_tag))
  return(clean_tag)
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
  
  full_path <- file.path(path, file_name)
  clean_tag <- build_clean_tag(entity, layer_name)
  
  tryCatch({
    if (config$storage$format == "parquet") {
      arrow::write_parquet(df, full_path)
    } else {
      utils::write.csv(df, full_path, row.names = FALSE)
    }
    
    log_debug("{get_indent(indent)}✅ Saved versioned file: {full_path}")
    log_rows_extracted(nrow(df), context = clean_tag, indent = indent)
    
  }, error = function(e) {
    log_step_error(paste("Saving", clean_tag), e$message, indent = indent)
    stop(glue("❌ Failed to write versioned file at {full_path}: {e$message}"))
  })
}

# -----------------------------------------
# 🗂️ Save as partitioned dataset
# -----------------------------------------
save_partitioned_dataset <- function(df, config, layer_name, entity, indent = 2) {
  
  path <- build_storage_path(config, layer_name, entity)
  dir.create(path, recursive = TRUE, showWarnings = FALSE)
  
  layer <- get_layer_config(config, layer_name)
  clean_tag <- build_clean_tag(entity, layer_name)
  
  if (identical(layer$mode, "overwrite") && dir.exists(path)) {
    unlink(path, recursive = TRUE)
    dir.create(path, recursive = TRUE, showWarnings = FALSE)
    log_debug("{get_indent(indent)}♻️ Overwriting partitioned dataset for {clean_tag}.")
  }
  
  tryCatch({
    arrow::write_dataset(
      df,
      path = path,
      partitioning = get_partition_columns(config),
      format = config$storage$format
    )
    
    log_debug("{get_indent(indent)}✅ Saved partitioned dataset: {path}")
    log_rows_extracted(nrow(df), context = clean_tag, indent = indent)
    
  }, error = function(e) {
    log_step_error(paste("Saving", clean_tag), e$message, indent = indent)
    stop(glue("❌ Failed to write partitioned dataset at {path}: {e$message}"))
  })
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
    save_versioned_file(df, config, layer_name, entity, indent = 2)
  } else if (save_as == "partitioned_dataset") {
    save_partitioned_dataset(df, config, layer_name, entity, indent = 2)
  } else {
    stop(glue("❌ Invalid save_as strategy '{save_as}' for layer: {layer_name}"))
  }
  
  # Cierre del bloque con medición de tiempo
  log_execution_time(start_time, context = paste("Save", clean_tag), indent = 2)
  
  invisible(NULL)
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
  
  # 3. Determine load strategy based on YAML (defaults to partitioned_dataset)
  save_as <- layer_cfg$save_as %||% "partitioned_dataset"
  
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
      files <- list.files(path, full.names = TRUE, recursive = TRUE)
      
      if (length(files) == 0) {
        stop(glue("No files found in directory: {path}"))
      }
      
      # Select the most recent physical file by modification time
      latest_file <- files[order(file.info(files)$mtime, decreasing = TRUE)][1]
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