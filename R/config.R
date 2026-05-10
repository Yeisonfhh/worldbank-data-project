# =========================================
# ⚙️ CONFIGURATION ENGINE
# =========================================
# Responsibilities:
# - Load and parse the main YAML configuration file
# - Validate structure, indicator mappings, and dependencies
# - Apply default settings for execution, storage, and logging
# - Resolve dynamic values (e.g., rolling dates, run IDs)
# - Provide helper functions to access specific config properties safely
# =========================================

library(yaml)
library(dplyr)
library(glue)
library(logger)

# -----------------------------------------
# 🚀 Load configuration
# -----------------------------------------
load_config <- function(path = "config/config.yaml") {
  
  # 🛠️ AJUSTE: Mismo diseño limpio y alineado que logging.R para la fase de inicio
  log_layout(layout_glue_generator("{format(time, '%Y-%m-%d %H:%M:%S')} [{sprintf('%-5s', as.character(level))}] {msg}"))
  log_info("🚀 Starting configuration load from: {path}")
  
  if (!file.exists(path)) {
    log_error("❌ Config file not found: {path}")
    stop(paste("Config file not found:", path))
  }
  
  # 🛡️ High-level error handling
  tryCatch({
    log_info("{get_indent(1)}📂 Reading YAML config file...")
    config <- yaml::read_yaml(path)
    
    log_info("{get_indent(1)}🔍 Validating base structure...")
    config <- validate_config(config)
    
    log_info("{get_indent(1)}🔍 Validating indicator mappings...")
    config <- validate_indicator_mappings(config)
    
    log_info("{get_indent(1)}🔗 Validating layer dependencies...")
    config <- validate_layer_dependencies(config)
    
    log_info("{get_indent(1)}⚙️ Applying default values...")
    config <- apply_defaults(config)
    
    log_info("{get_indent(1)}🔄 Resolving dynamic values...")
    config <- resolve_dynamic_values(config)
    
    log_info("🎉 Configuration loaded and validated successfully!")
    
    return(config)
    
  }, error = function(e) {
    log_error("💥 Critical error during configuration load: {e$message}")
    stop(e)
  })
}

# -----------------------------------------
# ✅ Validate base structure
# -----------------------------------------
validate_config <- function(config) {
  required <- c("project", "sources", "scope", "storage", "mappings", "layers")
  missing <- setdiff(required, names(config))
  
  if (length(missing) > 0) {
    msg <- paste("Missing fields:", paste(missing, collapse = ", "))
    log_error("❌ {msg}")
    stop(msg)
  }
  
  if (!(config$scope$countries$mode %in% c("all", "custom"))) {
    msg <- "Invalid scope.countries.mode. Use 'all' or 'custom'."
    log_error("❌ {msg}")
    stop(msg)
  }
  
  if (!(config$scope$indicators$mode %in% c("all", "custom"))) {
    msg <- "Invalid scope.indicators.mode. Use 'all' or 'custom'."
    log_error("❌ {msg}")
    stop(msg)
  }
  
  if (!(config$storage$format %in% c("parquet", "csv"))) {
    msg <- "Invalid storage.format. Use 'parquet' or 'csv'."
    log_error("❌ {msg}")
    stop(msg)
  }
  
  return(config)
}

# -----------------------------------------
# 🔍 Validate indicator mappings
# -----------------------------------------
validate_indicator_mappings <- function(config) {
  selected <- config$scope$indicators$list
  mapped <- names(config$mappings$indicators)
  
  missing <- setdiff(selected, mapped)
  
  if (length(missing) > 0) {
    msg <- paste("Missing mappings for indicators:", paste(missing, collapse = ", "))
    log_error("❌ {msg}")
    stop(msg)
  }
  
  return(config)
}

# -----------------------------------------
# 🔗 Validate layer dependencies
# -----------------------------------------
validate_layer_dependencies <- function(config) {
  layer_names <- names(config$layers)
  
  for (layer_name in layer_names) {
    layer <- config$layers[[layer_name]]
    deps <- layer$depends_on %||% character(0)
    
    if (length(deps) > 0) {
      missing_deps <- setdiff(deps, layer_names)
      
      if (length(missing_deps) > 0) {
        msg <- paste0("Layer '", layer_name, "' depends on missing layers: ", 
                      paste(missing_deps, collapse = ", "))
        log_error("❌ {msg}")
        stop(msg)
      }
    }
  }
  
  return(config)
}

# -----------------------------------------
# ⚙️ Apply default values
# -----------------------------------------
apply_defaults <- function(config) {
  config$execution$chunking$enabled <- config$execution$chunking$enabled %||% TRUE
  
  # 💡 NUEVA LÍNEA: Valor por defecto para el modo dinámico (seguridad)
  config$execution$chunking$dynamic_mode <- config$execution$chunking$dynamic_mode %||% FALSE 
  
  config$execution$chunking$chunk_size <- config$execution$chunking$chunk_size %||% 20
  
  config$execution$parallelism$enabled <- config$execution$parallelism$enabled %||% FALSE
  config$execution$parallelism$workers <- config$execution$parallelism$workers %||% 2
  
  config$logging$level <- config$logging$level %||% "INFO"
  config$logging$path <- config$logging$path %||% "logs"
  
  config$storage$path <- config$storage$path %||% "data/"
  config$storage$format <- config$storage$format %||% "parquet"
  
  config$storage$naming$convention <- config$storage$naming$convention %||%
    "{source}_{entity}_{layer}_{timestamp}"
  
  config$storage$naming$timestamp_format <- config$storage$naming$timestamp_format %||%
    "%Y%m%d_%H%M%S"
  
  return(config)
}

# -----------------------------------------
# 🔄 Resolve dynamic values
# -----------------------------------------
resolve_dynamic_values <- function(config) {
  if (is.null(config$scope$date_range$type)) {
    config$scope$date_range$type <- "static"
  }
  
  if (config$scope$date_range$type == "rolling") {
    years_back <- config$scope$date_range$rolling$years_back %||% 10
    current_year <- as.numeric(format(Sys.Date(), "%Y"))
    
    config$scope$date_range$start <- current_year - years_back
    config$scope$date_range$end <- current_year
  }
  
  config$runtime <- list(
    run_id = paste0("run_", format(Sys.time(), "%Y%m%d_%H%M%S")),
    run_date = Sys.Date(),
    run_time = Sys.time()
  )
  
  return(config)
}

# -----------------------------------------
# 🔗 Resolve indicator codes
# -----------------------------------------
resolve_indicator_codes <- function(config) {
  sapply(config$scope$indicators$list, function(key) {
    config$mappings$indicators[[key]]$code
  })
}

# -----------------------------------------
# 🧠 Build semantic lookup table
# -----------------------------------------
build_indicator_lookup <- function(config) {
  bind_rows(lapply(names(config$mappings$indicators), function(key) {
    m <- config$mappings$indicators[[key]]
    data.frame(
      indicator_key = key,
      code = m$code,
      description = m$description %||% NA,
      unit = m$unit %||% NA,
      category = m$category %||% NA,
      stringsAsFactors = FALSE
    )
  }))
}

# -----------------------------------------
# 🔄 Apply semantic mapping
# -----------------------------------------
apply_indicator_mapping <- function(df, config) {
  lookup <- build_indicator_lookup(config)
  df %>%
    left_join(lookup, by = c("indicator_code" = "code")) %>%
    mutate(indicator = indicator_key)
}

# -----------------------------------------
# 🌍 Get countries from config
# -----------------------------------------
get_countries_from_config <- function(config, countries_df = NULL) {
  mode <- config$scope$countries$mode
  
  if (mode == "custom") {
    return(config$scope$countries$list)
  }
  
  if (mode == "all") {
    if (is.null(countries_df)) {
      msg <- "countries_df is required when countries.mode = 'all'"
      log_error("❌ {msg}")
      stop(msg)
    }
    
    df <- countries_df
    
    if (isTRUE(config$scope$countries$filters$exclude_aggregates)) {
      if ("region.value" %in% names(df)) {
        df <- df %>% filter(region.value != "Aggregates")
      }
    }
    return(df$id)
  }
  
  msg <- "Invalid countries.mode."
  log_error("❌ {msg}")
  stop(msg)
}

# -----------------------------------------
# 📦 Get layer configuration
# -----------------------------------------
get_layer_config <- function(config, layer_name) {
  layer <- config$layers[[layer_name]]
  
  if (is.null(layer)) {
    msg <- paste("Layer not found in config:", layer_name)
    log_error("❌ {msg}")
    stop(msg)
  }
  
  return(layer)
}

# -----------------------------------------
# 💾 Build storage path
# -----------------------------------------
build_storage_path <- function(config, layer_name, entity) {
  glue("{config$storage$path}{layer_name}/{entity}/")
}

# -----------------------------------------
# 🕒 Generate timestamp
# -----------------------------------------
generate_timestamp <- function(config) {
  format(Sys.time(), config$storage$naming$timestamp_format)
}

# -----------------------------------------
# 🏷️ Build file name
# -----------------------------------------
build_file_name <- function(config, layer_name, entity, source_name = "worldbank", ext = "parquet") {
  timestamp <- generate_timestamp(config)
  template <- config$storage$naming$convention
  
  name <- template
  name <- gsub("\\{source\\}", source_name, name)
  name <- gsub("\\{entity\\}", entity, name)
  name <- gsub("\\{layer\\}", layer_name, name)
  name <- gsub("\\{timestamp\\}", timestamp, name)
  
  paste0(name, ".", ext)
}

# -----------------------------------------
# 📐 Get partition columns
# -----------------------------------------
get_partition_columns <- function(config) {
  if (isTRUE(config$storage$partitioning$enabled)) {
    return(config$storage$partitioning$columns)
  }
  return(NULL)
}

# -----------------------------------------
# ⚙️ Get execution settings
# -----------------------------------------
get_execution_config <- function(config) {
  list(
    # Aplicamos isTRUE() para mayor seguridad en los booleanos
    chunking_enabled = isTRUE(config$execution$chunking$enabled),
    
    # 💡 NUEVA LÍNEA: Extraemos la configuración del YAML
    dynamic_mode     = isTRUE(config$execution$chunking$dynamic_mode), 
    
    chunk_size       = config$execution$chunking$chunk_size,
    parallel_enabled = isTRUE(config$execution$parallelism$enabled),
    workers          = config$execution$parallelism$workers,
    layer_order      = config$execution$layer_order
  )
}

# -----------------------------------------
# 🌐 Get API configuration
# -----------------------------------------
get_api_config <- function(config, source = "worldbank") {
  api <- config$sources[[source]]
  
  if (is.null(api)) {
    msg <- paste("Source not found:", source)
    log_error("❌ {msg}")
    stop(msg)
  }
  
  if (!isTRUE(api$enabled)) {
    msg <- paste("Source is disabled:", source)
    log_error("❌ {msg}")
    stop(msg)
  }
  
  return(api)
}

# -----------------------------------------
# 📅 Get date range
# -----------------------------------------
get_date_range <- function(config) {
  list(
    start = config$scope$date_range$start,
    end = config$scope$date_range$end
  )
}