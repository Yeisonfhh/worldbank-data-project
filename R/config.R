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
# ⚙️ Load configuration
# -----------------------------------------
load_config <- function(path = "config/config.yaml") {
  log_info("⚙️ Loading configuration: {path}")
  
  if (!file.exists(path)) {
    log_error("❌ Config file not found: {path}")
    stop(paste("Config file not found:", path))
  }
  
  # 🛡️ High-level error handling
  tryCatch({
    log_info("{get_indent(1)}📄 Reading YAML configuration...")
    config <- yaml::read_yaml(path)
    
    log_info("{get_indent(1)}🔍 Validating base structure...")
    config <- validate_config(config)
    
    log_info("{get_indent(1)}🔍 Validating indicator mappings...")
    config <- validate_indicator_mappings(config)
    
    log_info("{get_indent(1)}🔗 Validating layer dependencies...")
    config <- validate_layer_dependencies(config)
    
    log_info("{get_indent(1)}🛠️ Applying default values...")
    config <- apply_defaults(config)
    
    log_info("{get_indent(1)}⚙️ Resolving dynamic values...")
    config <- resolve_dynamic_values(config)
    attr(config, "config_fingerprint") <- unname(tools::md5sum(path))
    
    log_info("✅ Configuration loaded and validated successfully!")
    
    return(config)
    
  }, error = function(e) {
    log_error("❌ Configuration loading failed: {e$message}")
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

  country_filters <- config$scope$countries$filters %||% list()
  regions <- normalize_country_regions(country_filters$regions)
  if (length(regions) > 0L && config$scope$countries$mode != "all") {
    stop("scope.countries.filters.regions is supported only when scope.countries.mode is 'all'.")
  }
  country_filters$regions <- regions
  config$scope$countries$filters <- country_filters

  if (isTRUE(config$data_quality$checks$ranges)) {
    stop("data_quality.checks.ranges is not implemented; set it to false.")
  }
  
  if (!(config$storage$format %in% c("parquet", "csv"))) {
    msg <- "Invalid storage.format. Use 'parquet' or 'csv'."
    log_error("❌ {msg}")
    stop(msg)
  }

  if (!is.null(config$logging$level)) {
    tryCatch(
      normalize_log_level(config$logging$level),
      error = function(e) stop(e$message, call. = FALSE)
    )
  }
  if (!is.null(config$logging$file_level)) {
    tryCatch(
      normalize_log_level(config$logging$file_level),
      error = function(e) stop(e$message, call. = FALSE)
    )
  }
  max_files <- config$logging$retention$max_files %||% 30
  if (!is.numeric(max_files) || length(max_files) != 1L || is.na(max_files) ||
      max_files < 1 || max_files != as.integer(max_files)) {
    stop("logging.retention.max_files must be a positive integer.")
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

# Normalize the YAML representation of the country-region sequence.
normalize_country_regions <- function(regions) {
  regions <- regions %||% character()
  if (is.list(regions) && length(regions) == 0L) {
    return(character())
  }
  if (!is.character(regions) || anyNA(regions) || any(!nzchar(trimws(regions)))) {
    stop("scope.countries.filters.regions must be a character vector of non-empty region names.")
  }
  unique(trimws(regions))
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
  config$logging$file_level <- config$logging$file_level %||% "DEBUG"
  config$logging$path <- config$logging$path %||% "logs"
  config$logging$retention$max_files <- config$logging$retention$max_files %||% 30
  
  config$storage$path <- config$storage$path %||% "data/"
  config$storage$format <- config$storage$format %||% "parquet"
  config$storage$require_matching_manifest <- config$storage$require_matching_manifest %||% TRUE
  
  config$storage$naming$convention <- config$storage$naming$convention %||%
    "{source}_{entity}_{run_id}"
  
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
    run_id = generate_run_id(),
    run_date = Sys.Date(),
    run_time = Sys.time()
  )
  
  return(config)
}

# -----------------------------------------
# 🔗 Resolve indicator codes
# -----------------------------------------
resolve_indicator_codes <- function(config) {
  if (config$scope$indicators$mode == "all") {
    return(unname(sapply(config$mappings$indicators, function(mapping) mapping$code)))
  }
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
    regions <- normalize_country_regions(config$scope$countries$filters$regions)

    if (length(regions) > 0L) {
      if (!"region.value" %in% names(df)) {
        stop("Country metadata is missing 'region.value', required by scope.countries.filters.regions.")
      }

      available_regions <- unique(as.character(df$region.value))
      available_regions <- setdiff(available_regions[!is.na(available_regions)], "Aggregates")
      unknown_regions <- setdiff(unique(trimws(regions)), available_regions)
      if (length(unknown_regions) > 0L) {
        stop(
          paste0(
            "Unknown country region(s): ",
            paste(unknown_regions, collapse = ", "),
            "."
          )
        )
      }

      df <- df %>% filter(region.value %in% regions)
    }
    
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