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

library(httr)
library(jsonlite)
library(dplyr)
library(purrr)
library(glue)
# progressr se carga condicionalmente abajo para el paralelismo

# -----------------------------------------
# 📦 Fetch a single API page safely
# -----------------------------------------
fetch_page <- function(url, retries, timeout_sec) {
  
  # 🚀 OPTIMIZACIÓN: Reducimos el sleep artificial. 
  # Confiamos en RETRY para manejar límites reales de la API.
  Sys.sleep(0.05) 
  
  log_debug("{get_indent(2)}📡 Requesting URL: {url}")
  
  response <- RETRY(
    "GET",
    url,
    times = retries,
    terminate_on = c(400, 401, 403, 404),
    pause_min = 1,
    pause_cap = 8,
    timeout(timeout_sec)
  )
  
  if (status_code(response) != 200) {
    log_warn("{get_indent(2)}⚠️ Failed request with status: {status_code(response)} | URL: {url}")
    return(tibble())
  }
  
  content_text <- content(response, as = "text", encoding = "UTF-8")
  parsed <- fromJSON(content_text, flatten = TRUE)
  
  # World Bank API returns metadata in [[1]] and data in [[2]]
  data <- parsed[[2]]
  
  if (is.null(data) || !inherits(data, "data.frame") || nrow(data) == 0) {
    log_debug("{get_indent(2)}⚠️ Parsed response contains no data (empty records).")
    return(tibble())
  }
  
  as_tibble(data)
}

# -----------------------------------------
# 🌍 Get all countries from World Bank safely
# -----------------------------------------
get_all_countries <- function(api_config) {
  
  log_info("{get_indent(2)}🌍 Fetching master list from World Bank API...")
  page <- 1
  all_pages <- list()
  
  repeat {
    url <- glue("{api_config$base_url}country?format={api_config$format}&page={page}")
    data <- fetch_page(URLencode(url), api_config$request$retries, api_config$request$timeout)
    
    if (nrow(data) == 0) {
      log_debug("{get_indent(2)}🏁 Reached end of pagination at page {page - 1}.")
      break
    }
    
    log_debug("{get_indent(2)}⬇️ Fetched page {page} with {nrow(data)} records.")
    all_pages[[page]] <- data
    page <- page + 1
  }
  
  if (length(all_pages) == 0) {
    log_warn("{get_indent(2)}⚠️ No metadata fetched from the API.")
    return(tibble())
  }
  
  final_data <- bind_rows(all_pages)
  log_info("{get_indent(2)}🧩 Consolidated total of {nrow(final_data)} metadata records.")
  
  return(final_data)
}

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

# -----------------------------------------
# 📥 Extract one country + one indicator
# -----------------------------------------
extract_country_indicator <- function(country_code, indicator_code, config) {
  
  api <- get_api_config(config)
  dr <- get_date_range(config)
  
  log_debug("{get_indent(2)}📥 Fetching Country: {country_code} | Indicator: {indicator_code}")
  
  page <- 1
  all_pages <- list()
  
  repeat {
    url <- build_wb_url( # Comes from utils.R
      base_url = api$base_url,
      country = country_code,
      indicator = indicator_code,
      start = dr$start,
      end = dr$end,
      format = api$format,
      per_page = api$request$per_page,
      page = page
    )
    
    data <- fetch_page(url, api$request$retries, api$request$timeout)
    
    if (nrow(data) == 0) break
    
    log_debug("{get_indent(2)}⬇️ Retrieved page {page} for {country_code}-{indicator_code} ({nrow(data)} records).")
    all_pages[[page]] <- data
    page <- page + 1
  }
  
  if (length(all_pages) == 0) return(tibble())
  bind_rows(all_pages)
}

# -----------------------------------------
# 📦 Extract one chunk using BATCHING (Optimized)
# -----------------------------------------
extract_chunk <- function(country_chunk, config) {
  
  indicator_codes <- resolve_indicator_codes(config)
  results <- list()
  idx <- 1
  
  # 🚀 BATCHING: "PER;BRA;CHL;..." (La API interpreta ';' como un 'OR')
  country_batch_string <- paste(country_chunk, collapse = ";")
  
  log_debug("{get_indent(2)}📦 Batching {length(country_chunk)} countries into one request.")
  
  for (indicator_code in indicator_codes) {
    
    # Una sola llamada para el lote de países
    raw <- extract_country_indicator(country_batch_string, indicator_code, config)
    
    if (nrow(raw) > 0) {
      # Al usar Batching, la API nos devuelve el ISO de cada país en 'countryiso3code'
      raw <- raw %>%
        mutate(
          source = "worldbank",
          indicator_requested = indicator_code,
          extracted_at = Sys.time(),
          run_id = config$runtime$run_id
        )
      
      results[[idx]] <- raw
      idx <- idx + 1
    }
  }
  
  if (length(results) == 0) return(tibble())
  
  bind_rows(results)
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
  chunks <- if (isTRUE(exec$chunking_enabled)) {
    
    final_chunk_size <- exec$chunk_size
    
    # Si el modo dinámico está ON y hay paralelismo, recalculamos matemáticamente
    if (isTRUE(exec$dynamic_mode) && isTRUE(exec$parallel_enabled)) {
      final_chunk_size <- ceiling(length(countries) / exec$workers)
      log_debug("{get_indent(2)}🧠 Dynamic mode: ON. Calculated optimal chunk size: {final_chunk_size}")
    } else {
      log_debug("{get_indent(2)}📋 Dynamic mode: OFF. Using fixed chunk size from config: {final_chunk_size}")
    }
    
    split_into_chunks(countries, final_chunk_size)
  } else {
    list(countries)
  }
  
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
    future::plan(future::multisession, workers = exec$workers)
    
    progressr::with_progress({
      p <- progressr::progressor(steps = length(chunks))
      
      results <- furrr::future_map(
        chunks,
        function(chk) {
          res <- extract_chunk(chk, config)
          p() # Enviamos la señal a la barra de progreso maestra
          return(res)
        },
        .options = furrr::furrr_options(seed = TRUE)
      )
    })
    
    future::plan(future::sequential) # Reset plan when done
    log_info("{get_indent(2)}🤝 Completed parallel processing.")
    
  } else {
    log_info("{get_indent(2)}🚶 Running in sequential mode...")
    
    # Using map with progress visualization
    results <- purrr::imap(chunks, function(chk, i) {
      log_info("{get_indent(2)}⏳ Processing chunk {i} of {length(chunks)}...")
      extract_chunk(chk, config)
    })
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