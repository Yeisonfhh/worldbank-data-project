# =========================================
# 🚀 MAIN ROBUST PIPELINE (ORCHESTRATOR)
# =========================================
# Responsibilities:
# - Kill previous log states to prevent file leakage (Black Hole Strategy)
# - Load modules and initialize configuration/logging
# - Orchestrate Bronze, Silver, and Gold transitions
# - Handle missing in-memory objects by loading from disk
# - Free up RAM (garbage collection) between layers
# - Generate automatic documentation upon success
# =========================================

# 🤫 1. SUPRIMIR RUIDO DE LIBRERÍAS (Consola limpia desde el milisegundo 0)
suppressPackageStartupMessages({
  library(logger)
  library(stringr) # Para la manipulación limpia de textos
  
  # Load all modules
  source("R/config.R")
  source("R/logging.R")
  source("R/utils.R")
  source("R/extract.R")
  source("R/transform.R")
  source("R/load.R")
  source("R/generate_dictionary.R") # 📚 Integrado: Módulo de documentación
})

# -----------------------------------------
# ⚙️ Execute Pipeline
# -----------------------------------------
run_pipeline <- function(config_path = "config/config.yaml") {
  
  # 🧹 ABSOLUTE LOGGER RESET (BLACK HOLE STRATEGY)
  log_appender(appender_stdout, index = 1)
  log_appender(function(...) { invisible() }, index = 2) 
  log_layout(layout_glue_generator("{format(time, '%Y-%m-%d %H:%M:%S')} [{sprintf('%-5s', as.character(level))}] {msg}"), index = 1)
  
  # 💥 2. LOGGER FIRST: El Logger nace antes que cualquier otra cosa
  # Nota: Si tu init_logger dependía del 'config' para saber dónde guardar el log, 
  # es posible que necesites leer el yaml de forma cruda aquí primero:
  raw_config <- yaml::read_yaml(config_path)
  init_logger(raw_config) 
  
  # 🔧 3. BOOTSTRAPPING (¡Ahora estos mensajes SÍ se guardarán en el .log!)
  log_info("🔧 BOOTSTRAPPING ENVIRONMENT...")
  log_info("🚀 Starting configuration load from: {config_path}")
  
  # 1. Load and validate system configuration
  config <- load_config(config_path)
  
  start_time <- Sys.time()
  
  log_info("==================================================")
  log_info("🚀 STARTING PIPELINE: {toupper(config$project$name)}")
  log_info("🆔 RUN ID: {config$runtime$run_id}")
  log_info("==================================================")
  
  # 🛡️ Global Error Catching
  tryCatch({
    
    # -----------------------------------------
    # 🥉 BRONZE LAYER (Ingestion)
    # -----------------------------------------
    raw_indicators <- NULL
    raw_metadata <- NULL
    
    if (isTRUE(config$layers$bronze$enabled)) {
      log_step_start("Executing Layer: Bronze", emoji = "🥉", indent = 0)
      layer_start_time <- Sys.time()
      
      # 1. Extract and Persist Country Metadata
      raw_metadata <- extract_metadata(config)
      
      if (!is.null(raw_metadata)) {
        save_layer(raw_metadata, config, "bronze", dataset_name = config$storage$datasets$metadata)
      }
      
      # 2. Extract and Persist Indicators
      raw_indicators <- extract_data(config, country_metadata = raw_metadata) 
      save_layer(raw_indicators, config, "bronze", dataset_name = config$storage$datasets$indicators)
      
      # Cierre y medición de la capa completa
      log_execution_time(layer_start_time, context = "Bronze Layer Total", indent = 1)
    }
    
    # -----------------------------------------
    # 🥈 SILVER LAYER (Cleaning & Standardization)
    # -----------------------------------------
    clean_indicators <- NULL
    clean_metadata <- NULL
    
    if (isTRUE(config$layers$silver$enabled)) {
      log_step_start("Executing Layer: Silver", emoji = "🥈", indent = 0)
      layer_start_time <- Sys.time()
      
      # --- Process Indicators ---
      if (is.null(raw_indicators)) {
        log_info("{get_indent(1)}⚠️ Bronze indicators not in memory. Recovering from disk...")
        raw_indicators <- load_latest_layer(config, "bronze", dataset_name = config$storage$datasets$indicators)
      }
      
      clean_indicators <- transform_data(raw_indicators, config)
      save_layer(clean_indicators, config, "silver", dataset_name = config$storage$datasets$indicators)
      
      # --- Process Metadata ---
      if (isTRUE(config$scope$metadata$enabled)) {
        if (is.null(raw_metadata)) {
          log_info("{get_indent(1)}⚠️ Bronze metadata not in memory. Recovering from disk...")
          raw_metadata <- load_latest_layer(config, "bronze", dataset_name = config$storage$datasets$metadata)
        }
        
        clean_metadata <- clean_country_metadata(raw_metadata)
        save_layer(clean_metadata, config, "silver", dataset_name = config$storage$datasets$metadata)
      }
      
      # 🧹 Free up RAM
      suppressWarnings(rm(raw_indicators, raw_metadata))
      gc()
      log_debug("{get_indent(1)}🧹 Freed RAM and ran garbage collection.")
      
      # Cierre y medición de la capa completa
      log_execution_time(layer_start_time, context = "Silver Layer Total", indent = 1)
    }
    
    # -----------------------------------------
    # 🥇 GOLD LAYER (Business Analytics)
    # -----------------------------------------
    if (isTRUE(config$layers$gold$enabled)) {
      log_step_start("Executing Layer: Gold", emoji = "🥇", indent = 0)
      layer_start_time <- Sys.time()
      
      # --- Process Indicators ---
      if (is.null(clean_indicators)) {
        log_info("{get_indent(1)}⚠️ Silver indicators not in memory. Recovering from disk...")
        clean_indicators <- load_latest_layer(config, "silver", dataset_name = config$storage$datasets$indicators)
      }
      
      gold_indicators <- build_gold(clean_indicators)
      save_layer(gold_indicators, config, "gold", dataset_name = config$storage$datasets$indicators)
      
      # --- Process Metadata ---
      if (isTRUE(config$scope$metadata$enabled)) {
        if (is.null(clean_metadata)) {
          log_info("{get_indent(1)}⚠️ Silver metadata not in memory. Recovering from disk...")
          clean_metadata <- load_latest_layer(config, "silver", dataset_name = config$storage$datasets$metadata)
        }
        
        gold_metadata <- build_gold_metadata(clean_metadata)
        save_layer(gold_metadata, config, "gold", dataset_name = config$storage$datasets$metadata)
      }
      
      # 🧹 Free up RAM
      suppressWarnings(rm(clean_indicators, clean_metadata, gold_indicators, gold_metadata))
      gc()
      log_debug("{get_indent(1)}🧹 Freed RAM and ran garbage collection.")
      
      # Cierre y medición de la capa completa
      log_execution_time(layer_start_time, context = "Gold Layer Total", indent = 1)
    }
    
    # -----------------------------------------
    # 📚 GENERATE DOCUMENTATION
    # -----------------------------------------
    log_info("==================================================")
    log_info("📚 GENERATING AUTO-DOCUMENTATION")
    generate_data_dictionary(
      config_path = config_path, 
      output_path = "docs/data_dictionary.md"
    )
    
    # -----------------------------------------
    # ✅ WRAP UP
    # -----------------------------------------
    log_info("==================================================")
    
    # Tiempo total
    log_execution_time(start_time, context = "Total Pipeline", indent = 0)
    
    log_info("✅ PIPELINE EXECUTED SUCCESSFULLY.")
    log_info("==================================================")
    
  }, error = function(e) {
    log_error("💥 Fatal pipeline error: {e$message}")
    stop(e)
  })
}