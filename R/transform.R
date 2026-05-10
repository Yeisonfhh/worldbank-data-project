# =========================================
# 🔄 TRANSFORM MODULE
# =========================================
# Responsibilities:
# - Standardize raw API columns (ISO3 Codes, Year, Value)
# - Clean values and filter invalid/missing records
# - Apply semantic indicator names mapping
# - Track data loss and run data quality checks
# - Build Silver dataset (Cleaned & Standardized)
# - Build Gold dataset (Pivoted for Analysis)
# - Handle Country Metadata (Dimension Table)
# =========================================

library(dplyr)
library(tidyr)
library(stringr) # 💡 ADDED: Required for string manipulation in metadata

# =========================================
# ⚪ SILVER LAYER: COUNTRY METADATA
# =========================================

# -----------------------------------------
# ⚪ Build Silver dataset (MAIN FUNCTION: Metadata)
# -----------------------------------------
clean_country_metadata <- function(df) {
  
  log_step_start("Transformation: Country Metadata", emoji = "🔄", indent = 1)
  start_time <- Sys.time()
  
  if (nrow(df) == 0) {
    log_warn("{get_indent(2)}⚠️ Received empty dataframe. Skipping Country Metadata transformation.")
    return(df)
  }
  
  log_transformation("Selection", "Retained: country_code, country_name, region, income_level, capital, lat/lon", indent = 2)
  log_transformation("Filtering", "Excluded invalid regions and global aggregates", indent = 2)
  
  clean_meta <- df %>%
    rename_with(~ str_to_lower(str_replace_all(.x, "\\.", "_"))) %>%
    select(
      country_code = id,
      country_name = name,
      region = region_value,
      income_level = incomelevel_value,
      capital = capitalcity,
      longitude,
      latitude
    ) %>%
    # Remove global/regional aggregates that are not real countries
    filter(region != "NA" & region != "Aggregates") %>%
    mutate(
      longitude = as.numeric(longitude),
      latitude = as.numeric(latitude)
    )
  
  log_subtask(sprintf("Cleaned %d valid countries.", nrow(clean_meta)), emoji = "✨", indent = 2)
  
  log_execution_time(start_time, context = "Transformation", indent = 2)
  
  return(clean_meta)
}


# =========================================
# ⚪ SILVER LAYER: INDICATORS
# =========================================

# -----------------------------------------
# 🧹 Clean raw World Bank data (Indicators)
# -----------------------------------------
clean_data <- function(df) {
  
  if (nrow(df) == 0) return(df)
  
  initial_rows <- nrow(df)
  
  # Safely check if enrichment columns exist from extraction layer
  has_source <- "source" %in% names(df)
  has_extracted_at <- "extracted_at" %in% names(df)
  has_run_id <- "run_id" %in% names(df)
  
  df_cleaned <- df %>%
    transmute(
      source = if (has_source) source else "worldbank",
      country_code = .data[["countryiso3code"]],
      country = .data[["country.value"]],
      indicator_code = .data[["indicator.id"]],
      indicator_name = .data[["indicator.value"]],
      year = as.integer(.data[["date"]]),
      value = as.numeric(.data[["value"]]),
      extracted_at = if (has_extracted_at) extracted_at else Sys.time(),
      run_id = if (has_run_id) run_id else NA_character_
    ) %>%
    # Filter out rows missing critical dimensional keys
    filter(!is.na(country_code), !is.na(indicator_code), !is.na(year))
  
  diff <- initial_rows - nrow(df_cleaned)
  if (diff > 0) {
    log_transformation("Filtering", sprintf("Removed %s rows missing critical keys (country, indicator, year)", format(diff, big.mark = ',')), indent = 2)
  }
  
  return(df_cleaned)
}

# -----------------------------------------
# 🔄 Apply semantic mapping (Indicators)
# -----------------------------------------
apply_semantic_layer <- function(df, config) {
  
  if (nrow(df) == 0) return(df)
  
  log_subtask("Applying semantic indicator name mapping", indent = 2)
  
  # apply_indicator_mapping comes from config.R
  apply_indicator_mapping(df, config) %>%
    mutate(
      indicator_label = indicator_name
    )
}

# -----------------------------------------
# 🧪 Data quality checks (Indicators)
# -----------------------------------------
run_data_quality_checks <- function(df, config) {
  
  if (!isTRUE(config$data_quality$enabled) || nrow(df) == 0) {
    return(df)
  }
  
  # 1. Handle Duplicates
  if (isTRUE(config$data_quality$checks$duplicates)) {
    rows_before <- nrow(df)
    df <- distinct(df)
    diff <- rows_before - nrow(df)
    if (diff > 0) log_transformation("Data Quality", sprintf("Removed %s duplicate rows", format(diff, big.mark = ',')), indent = 2)
  }
  
  # 2. Handle Null Values
  if (isTRUE(config$data_quality$checks$nulls)) {
    rows_before <- nrow(df)
    df <- df %>% filter(!is.na(value))
    diff <- rows_before - nrow(df)
    if (diff > 0) log_transformation("Data Quality", sprintf("Removed %s quality rows (NULLs)", format(diff, big.mark = ',')), indent = 2)
  }
  
  return(df)
}

# -----------------------------------------
# ⚪ Build Silver dataset (MAIN FUNCTION: Indicators)
# -----------------------------------------
transform_data <- function(df, config) {
  
  log_step_start("Transformation: Indicators", emoji = "🔄", indent = 1)
  start_time <- Sys.time()
  
  if (nrow(df) == 0) {
    log_warn("{get_indent(2)}⚠️ Received empty dataframe. Skipping Indicators transformation.")
    return(df)
  }
  
  result <- df %>%
    clean_data() %>%
    apply_semantic_layer(config) %>%
    run_data_quality_checks(config)
  
  log_execution_time(start_time, context = "Transformation", indent = 2)
  
  return(result)
}


# =========================================
# 🟡 GOLD LAYER: COUNTRY METADATA
# =========================================

# -----------------------------------------
# 🟡 Build Gold dataset (MAIN FUNCTION: Metadata)
# -----------------------------------------
build_gold_metadata <- function(df) {
  
  log_step_start("Preparation: Country Metadata", emoji = "🏷️", indent = 1)
  start_time <- Sys.time()
  
  if (nrow(df) == 0) {
    log_warn("{get_indent(2)}⚠️ Received empty dataframe. Skipping Country Metadata preparation.")
    return(df)
  }
  
  log_transformation("Deduplication", "Ensuring uniqueness per country_code", indent = 2)
  log_subtask("Sorting dimensional table by region and country_name", indent = 2)
  
  # Prepare the dimensional table for BI
  gold_meta <- df %>%
    arrange(region, country_name) %>%
    distinct(country_code, .keep_all = TRUE) # Ensure uniqueness per country
  
  log_debug("{get_indent(2)}📐 Prepared dimension. Rows: {nrow(gold_meta)}.")
  
  log_execution_time(start_time, context = "Preparation", indent = 2)
  
  return(gold_meta)
}


# =========================================
# 🟡 GOLD LAYER: INDICATORS
# =========================================

# -----------------------------------------
# 🟡 Build Gold dataset (MAIN FUNCTION: Indicators)
# -----------------------------------------
build_gold <- function(df) {
  
  log_step_start("Pivoting: Indicators", emoji = "🔀", indent = 1)
  start_time <- Sys.time()
  
  if (nrow(df) == 0) {
    log_warn("{get_indent(2)}⚠️ Received empty dataframe. Skipping Indicators pivoting.")
    return(df)
  }
  
  log_transformation("Reshaping", "Long-to-Wide conversion (Pivot)", indent = 2)
  log_subtask("Index keys: country_code, country, year", indent = 2)
  log_subtask("Pivoted columns: indicator names", indent = 2)
  log_subtask("Values: Aggregated using mean(value)", indent = 2)
  
  df_gold <- df %>%
    select(country_code, country, year, indicator, value) %>%
    pivot_wider(
      names_from = indicator,
      values_from = value,
      values_fn = list(value = ~ mean(.x, na.rm = TRUE))
    ) %>%
    arrange(country_code, year)
  
  log_debug("{get_indent(2)}📐 Completed pivot. Dimensions: {nrow(df_gold)} x {ncol(df_gold)}.")
  
  log_execution_time(start_time, context = "Pivoting", indent = 2)
  
  return(df_gold)
}