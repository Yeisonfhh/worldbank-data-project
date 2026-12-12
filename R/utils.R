# =========================================
# 🧰 UTILS MODULE
# =========================================
# Responsibilities:
# - Provide pure helper functions used across the project
# - Handle data structures (chunking, safe extraction)
# - Build API endpoints securely
# - Provide execution resilience (retries)
# - Build storage paths and file names dynamically
# =========================================

library(glue)

# -----------------------------------------
# 🔧 Null coalescing operator (Global)
# -----------------------------------------
`%||%` <- function(a, b) if (!is.null(a)) a else b

generate_run_id <- function() {
  timestamp <- format(Sys.time(), "%Y%m%d_%H%M%S")
  random_suffix <- sub("^id", "", basename(tempfile(pattern = "id")))
  random_suffix <- gsub("[^A-Za-z0-9]", "", random_suffix)
  if (!nzchar(random_suffix)) {
    stop("Unable to generate a unique run ID suffix.", call. = FALSE)
  }
  paste0("run_", timestamp, "_", random_suffix)
}

# -----------------------------------------
# 🔹 Split vector into chunks
# -----------------------------------------
split_into_chunks <- function(x, size = 20) {
  
  if (length(x) == 0) return(list())
  if (size <= 0) stop("❌ Chunk size must be strictly greater than 0.")
  
  split(x, ceiling(seq_along(x) / size))
}

# -----------------------------------------
# 🌐 Build World Bank API URL
# -----------------------------------------
# World Bank API endpoint is called one indicator at a time
build_wb_url <- function(base_url, country, indicator, start, end, format, per_page, page = 1) {
  
  raw_url <- glue(
    "{base_url}country/{country}/indicator/{indicator}",
    "?date={start}:{end}",
    "&format={format}",
    "&per_page={per_page}",
    "&page={page}"
  )
  
  # URLencode ensures any spaces or special characters are safely encoded for the web
  return(URLencode(as.character(raw_url)))
}

# -----------------------------------------
# 🧪 Safe first value
# -----------------------------------------
# Extracts the first value safely, avoiding out-of-bounds errors
safe_first <- function(x) {
  
  if (is.null(x) || length(x) == 0 || is.na(x[1])) {
    return(NULL)
  }
  
  x[[1]]
}

# -----------------------------------------
# 🔄 Retry mechanism for flaky APIs
# -----------------------------------------
# Executes an expression and retries it if it fails. 
# Perfect for HTTP requests that might timeout temporarily.
with_retries <- function(expr, max_tries = 3, wait_seconds = 2) {
  
  for (i in 1:max_tries) {
    # Attempt to evaluate the expression, catching errors safely
    res <- tryCatch({
      eval(expr)
    }, error = function(e) e)
    
    # If the result is NOT an error, return it immediately (success!)
    if (!inherits(res, "error")) {
      return(res)
    }
    
    # If it failed but we still have tries left, wait and try again
    if (i < max_tries) {
      Sys.sleep(wait_seconds)
    } else {
      # If we run out of tries, throw the final error
      stop(glue("❌ Action failed after {max_tries} attempts. Last error: {res$message}"))
    }
  }
}

# =========================================
# 🗂️ STORAGE & CONFIG HELPERS
# =========================================

# -----------------------------------------
# 🗂️ Build Storage Path
# -----------------------------------------
build_storage_path <- function(config, layer_name, entity) {
  base_path <- config$storage$path %||% "data/"
  # Example: "data/bronze/indicators"
  file.path(base_path, layer_name, entity)
}

# -----------------------------------------
# 📄 Build File Name
# -----------------------------------------
build_file_name <- function(config, layer_name, entity, source_name = "worldbank", ext = "parquet") {
  
  # Fetch convention from YAML or fallback to default
  convention <- config$storage$naming$convention %||% "{source}_{entity}_{run_id}"
  ts_format <- config$storage$naming$timestamp_format %||% "%Y%m%d_%H%M%S"
  timestamp_str <- format(Sys.time(), ts_format)
  run_id <- config$runtime$run_id %||% NULL
  if (grepl("{run_id}", convention, fixed = TRUE) &&
      (is.null(run_id) || !nzchar(as.character(run_id)))) {
    stop("storage.naming.convention requires runtime.run_id.", call. = FALSE)
  }
  
  # Replace placeholders using glue
  base_name <- glue(
    convention,
    source = source_name,
    entity = entity,
    layer = layer_name,
    timestamp = timestamp_str,
    run_id = run_id %||% ""
  )
  
  # Example: wdi_country_metadata_run_20261212_113150_3ad823fc66c2.parquet
  return(paste0(base_name, ".", ext))
}

# -----------------------------------------
# ⚙️ Get Layer Configuration
# -----------------------------------------
get_layer_config <- function(config, layer_name) {
  layer_cfg <- config$layers[[layer_name]]
  
  if (is.null(layer_cfg)) {
    stop(glue("❌ Configuration for layer '{layer_name}' not found in config.yaml."))
  }
  
  return(layer_cfg)
}

# -----------------------------------------
# ✂️ Get Partition Columns
# -----------------------------------------
get_partition_columns <- function(config) {
  if (isTRUE(config$storage$partitioning$enabled)) {
    return(config$storage$partitioning$columns)
  }
  return(NULL)
}