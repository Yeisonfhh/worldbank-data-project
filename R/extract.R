# =========================================
# 🌐 EXTRACT MODULE (ROBUST & PARALLEL)
# =========================================
# Responsibilities:
# - Read countries dynamically
# - Call World Bank API gracefully (handling limits)
# - Handle pagination and chunking
# - Execute requests in parallel or sequentially
# - Return raw data for Bronze layer
# =========================================

library(dplyr)
library(purrr)
library(glue)
# progressr se carga condicionalmente abajo para el paralelismo

# -----------------------------------------
# 🌍 Get countries to process
# -----------------------------------------
get_countries_for_run <- function(config, in_memory_metadata = NULL) {
  
  if (config$scope$countries$mode == "custom") {
    log_info("{get_indent(2)}📍 Using custom scope list of {length(config$scope$countries$list)} countries.")
    return(config$scope$countries$list)
  }
  
  # 💡 LÓGICA INTELIGENTE: ¿Ya tenemos la metadata en memoria?
  if (!is.null(in_memory_metadata) && nrow(in_memory_metadata) > 0) {
    log_debug("{get_indent(2)}♻️ Reusing country list from in-memory metadata.")
    countries_df <- in_memory_metadata
  } else {
    # Solo llamamos a la API si la metadata no fue proveída
    api <- get_api_config(config)
    countries_df <- get_all_countries(api)
  }
  
  if (nrow(countries_df) == 0) {
    stop("❌ No countries returned. Halting execution.")
  }
  
  # Delegate to config function to apply exclusions (like Regions/Aggregates)
  final_countries <- get_countries_from_config(config, countries_df)
  log_info("{get_indent(2)}📍 Filtered metadata down to {length(final_countries)} custom countries.")
  
  return(final_countries)
}

# Split oversized batches and bound retries of transient gateway failures.
fetch_indicator_chunk_with_fallback <- function(
  country_chunk,
  indicator_code,
  config,
  fetch_fn = extract_country_indicator,
  fallback_depth = 0L,
  retry_events = NULL
) {
  country_batch <- paste(country_chunk, collapse = ";")
  result <- tryCatch(
    fetch_fn(country_batch, indicator_code, config),
    error = function(error) {
      message <- conditionMessage(error)
      request_too_large <- grepl(
        "status (413|414)",
        message,
        ignore.case = TRUE
      )
      transient_gateway_failure <- grepl(
        "status (502|503|504)|Timeout was reached|timed out|Failed to connect|Could not resolve",
        message,
        ignore.case = TRUE
      )
      retry_failed_chunks <- isTRUE(config$features$auto_retry_failed_chunks %||% TRUE)
      should_split <- request_too_large ||
        (retry_failed_chunks && transient_gateway_failure && fallback_depth < 5L)

      if (!should_split || length(country_chunk) <= 1L) {
        stop(error)
      }

      smaller_chunks <- split_into_chunks(country_chunk, ceiling(length(country_chunk) / 2))
      warning_message <- paste0(
        paste(rep("  ", 2L), collapse = ""),
        "⚠️ Request failed for ",
        length(country_chunk),
        " countries (",
        message,
        "); retrying as ",
        length(smaller_chunks),
        " smaller batches."
      )
      if (is.null(retry_events)) {
        log_warn(warning_message)
      } else {
        retry_events$messages <- c(retry_events$messages, warning_message)
      }
      bind_rows(lapply(smaller_chunks, function(smaller_chunk) {
        fetch_indicator_chunk_with_fallback(
          smaller_chunk,
          indicator_code,
          config,
          fetch_fn = fetch_fn,
          fallback_depth = fallback_depth + 1L,
          retry_events = retry_events
        )
      }))
    }
  )

  result
}

# -----------------------------------------
# 📦 Extract one chunk using BATCHING (Optimized)
# -----------------------------------------
extract_indicator_chunk <- function(country_chunk, indicator_code, config, retry_events = NULL) {
  log_debug(
    "{get_indent(2)}📡 Requesting {length(country_chunk)} countries for indicator {indicator_code}."
  )
  raw <- fetch_indicator_chunk_with_fallback(
    country_chunk,
    indicator_code,
    config,
    retry_events = retry_events
  )

  if (nrow(raw) == 0L) {
    return(tibble())
  }

  raw %>%
    mutate(
      source = "worldbank",
      indicator_requested = indicator_code,
      extracted_at = Sys.time(),
      run_id = config$runtime$run_id
    )
}

extract_chunk <- function(country_chunk, config) {
  indicator_codes <- resolve_indicator_codes(config)
  retry_events <- new.env(parent = emptyenv())
  retry_events$messages <- character()
  result <- bind_rows(lapply(indicator_codes, function(indicator_code) {
    extract_indicator_chunk(country_chunk, indicator_code, config, retry_events)
  }))
  attr(result, "retry_messages") <- retry_events$messages
  result
}

# Keep calculated dynamic chunks within the configured maximum request size.
split_countries_for_requests <- function(countries, exec) {
  if (length(countries) == 0) return(list())
  if (!isTRUE(exec$chunking_enabled)) return(list(countries))

  max_chunk_size <- as.integer(exec$chunk_size)
  if (length(max_chunk_size) != 1L || is.na(max_chunk_size) || max_chunk_size < 1L) {
    stop("Configured chunk_size must be a positive integer.")
  }

  chunk_size <- max_chunk_size
  if (isTRUE(exec$dynamic_mode) && isTRUE(exec$parallel_enabled)) {
    workers <- as.integer(exec$workers)
    if (length(workers) != 1L || is.na(workers) || workers < 1L) {
      stop("Configured parallel workers must be a positive integer.")
    }
    chunk_size <- min(max_chunk_size, ceiling(length(countries) / workers))
    log_debug("{get_indent(2)}⚙️ Dynamic chunk size: {chunk_size} (configured maximum: {max_chunk_size}).")
  } else {
    log_debug("{get_indent(2)}📋 Using configured maximum chunk size: {chunk_size}.")
  }

  split_into_chunks(countries, chunk_size)
}

# -----------------------------------------
# 🚀 Main extract function
# -----------------------------------------
extract_data <- function(config, country_metadata = NULL) {
  
  # Nivel de indentación 1 para el inicio del bloque
  log_step_start("Extraction: Indicators", emoji = "📥", indent = 1)
  start_time <- Sys.time()
  
  # Pasamos la metadata en memoria para evitar llamadas redundantes a la API
  countries <- get_countries_for_run(config, in_memory_metadata = country_metadata)
  
  if (length(countries) == 0) {
    stop("❌ No countries available for execution.")
  }
  
  exec <- get_execution_config(config)
  
  # --- 🧠 LÓGICA DE DECISIÓN DE CHUNKS ---
  chunks <- split_countries_for_requests(countries, exec)
  
  log_info("{get_indent(2)}✂️ Split {length(countries)} countries into {length(chunks)} chunk(s).")
  
  # ----------------------------
  # 🔹 Parallel vs Sequential execution
  # ----------------------------
  if (isTRUE(exec$parallel_enabled)) {
    
    log_info("{get_indent(2)}⚡ Running in parallel mode with {exec$workers} workers...")
    
    if (!requireNamespace("furrr", quietly = TRUE) || 
        !requireNamespace("future", quietly = TRUE) ||
        !requireNamespace("progressr", quietly = TRUE)) {
      stop("❌ Packages 'furrr', 'future', and 'progressr' required for parallel execution.")
    }
    
    # 💡 LÓGICA INTELIGENTE: Barra de progreso para el paralelismo
    previous_plan <- future::plan()
    on.exit(future::plan(previous_plan), add = TRUE)
    future::plan(future::multisession, workers = exec$workers)
    
    progressr::with_progress({
      p <- progressr::progressor(steps = length(chunks))
      
      results <- furrr::future_map2(
        chunks,
        seq_along(chunks),
        function(country_chunk, chunk_index) {
          result <- extract_chunk(country_chunk, config)
          p(message = sprintf("Completed country chunk %d of %d", chunk_index, length(chunks)))
          result
        },
        .options = furrr::furrr_options(
          seed = TRUE,
          scheduling = 1,
          stdout = TRUE,
          conditions = "condition"
        )
      )
    })
    
    future::plan(previous_plan)
    log_info("{get_indent(2)}✅ Parallel processing completed.")
    
  } else {
    log_info("{get_indent(2)}🚶 Running in sequential mode...")
    
    # Using map with progress visualization
    results <- purrr::imap(chunks, function(chk, i) {
      log_info("{get_indent(2)}⏳ Processing chunk {i} of {length(chunks)}...")
      extract_chunk(chk, config)
    })
  }
  
  for (chunk_index in seq_along(results)) {
    retry_messages <- attr(results[[chunk_index]], "retry_messages")
    if (length(retry_messages) > 0L) {
      for (retry_message in retry_messages) {
        log_warn("{get_indent(2)}[Chunk {chunk_index}/{length(results)}] {retry_message}")
      }
    }
    attr(results[[chunk_index]], "retry_messages") <- NULL
  }
  final_df <- bind_rows(results)
  
  # Cierre del bloque con la medición de tiempo en indentación 2
  log_execution_time(start_time, context = "Extraction", indent = 2)
  
  return(final_df)
}

# -----------------------------------------
# 🌍 Extract Country Metadata
# -----------------------------------------
# Description: Handles the conditional extraction of the master country list
#              and filters it based on the scope configuration.
# Returns: A tibble with country metadata or NULL if disabled
# -----------------------------------------
extract_metadata <- function(config) {
  
  # 1. Check if metadata extraction is enabled in config
  if (!isTRUE(config$scope$metadata$enabled)) {
    log_info("{get_indent(1)}⏭️ Skipping Country Metadata extraction (disabled in config).")
    return(NULL)
  }
  
  # Nivel de indentación 1 para el inicio del bloque
  log_step_start("Extraction: Country Metadata", emoji = "📥", indent = 1)
  start_time <- Sys.time()
  
  # 2. Get API configuration specifically for this call
  api_cfg <- get_api_config(config)
  
  # 3. Fetch data using the existing internal logic (Gets ALL countries first)
  raw_metadata <- get_all_countries(api_cfg)
  
  # 4. Apply "Custom" mode filter if configured
  if (config$scope$countries$mode == "custom" && nrow(raw_metadata) > 0) {
    custom_list <- config$scope$countries$list
    
    # Filter by either 3-letter ID or 2-letter ISO code to be safe
    raw_metadata <- raw_metadata %>%
      filter(id %in% custom_list | iso2Code %in% custom_list)
    
    log_info("{get_indent(2)}📍 Filtered metadata down to {nrow(raw_metadata)} custom countries.")
  }
  
  # 5. Final logging and return
  if (nrow(raw_metadata) > 0) {
    log_info("{get_indent(2)}✅ Successfully extracted metadata for {nrow(raw_metadata)} countries.")
  } else {
    log_warn("{get_indent(2)}⚠️ Extraction returned no records (check custom codes).")
  }
  
  # Cierre del bloque con la medición de tiempo en indentación 2
  log_execution_time(start_time, context = "Extraction", indent = 2)
  
  return(raw_metadata)
}