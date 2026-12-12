# =========================================
# 🔄 INDICATOR TRANSFORM MODULE
# =========================================
# Responsibilities:
# - Standardize raw API columns (ISO3 Codes, Year, Value)
# - Clean values and filter invalid/missing records
# - Apply semantic indicator names mapping
# - Track data loss and run data quality checks
# - Build Silver and Gold indicator datasets
# =========================================

library(dplyr)
library(tidyr)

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
    mutate(
      missing_key = is.na(country_code) | is.na(indicator_code) | is.na(year)
    )

  missing_key_rows <- sum(df_cleaned$missing_key)
  df_cleaned <- df_cleaned %>%
    filter(!missing_key) %>%
    select(-missing_key)
  
  if (missing_key_rows > 0) {
    log_transformation("Filtering", sprintf("Removed %s rows missing critical keys (country, indicator, year)", format(missing_key_rows, big.mark = ',')), indent = 2)
  }

  metrics <- quality_empty_metrics()
  metrics$extracted_rows <- as.integer(initial_rows)
  metrics$transformed_rows <- as.integer(nrow(df_cleaned))
  metrics$missing_key_rows <- as.integer(missing_key_rows)
  metrics$discarded_rows <- as.integer(initial_rows - nrow(df_cleaned))
  metrics$rejected_rows <- as.integer(missing_key_rows)
  set_quality_metrics(df_cleaned, metrics)
}

# -----------------------------------------
# 🔄 Apply semantic mapping (Indicators)
# -----------------------------------------
apply_semantic_layer <- function(df, config) {
  
  if (nrow(df) == 0) return(df)
  
  log_subtask("Applying semantic indicator name mapping", emoji = "🔗", indent = 2)
  
  # apply_indicator_mapping comes from config.R
  metrics <- get_quality_metrics(df)
  mapped <- apply_indicator_mapping(df, config)
  unmatched_rows <- sum(is.na(mapped$indicator))
  metrics$unmatched_mapping_rows <- as.integer(unmatched_rows)
  metrics$discarded_rows <- as.integer(metrics$discarded_rows + unmatched_rows)
  metrics$rejected_rows <- as.integer(metrics$rejected_rows + unmatched_rows)

  mapped %>%
    filter(!is.na(indicator)) %>%
    mutate(
      indicator_label = indicator_name
    ) %>%
    set_quality_metrics(metrics)
}

# -----------------------------------------
# 🧪 Data quality checks (Indicators)
# -----------------------------------------
run_data_quality_checks <- function(df, config) {
  
  if (!isTRUE(config$data_quality$enabled) || nrow(df) == 0) {
    return(df)
  }

  metrics <- get_quality_metrics(df)
  
  # 1. Handle Duplicates
  if (isTRUE(config$data_quality$checks$duplicates)) {
    rows_before <- nrow(df)
    if (all(c("country_code", "indicator_code", "year") %in% names(df))) {
      keys <- df %>% select(country_code, indicator_code, year)
      metrics$duplicate_key_rows <- as.integer(sum(duplicated(keys)))
    }
    df <- distinct(df)
    diff <- rows_before - nrow(df)
    metrics$duplicate_rows <- as.integer(diff)
    metrics$discarded_rows <- as.integer(metrics$discarded_rows + diff)
    if (diff > 0) log_transformation("Data Quality", sprintf("Removed %s duplicate rows", format(diff, big.mark = ',')), emoji = "🧹", indent = 2)
  }
  
  # 2. Handle Null Values
  if (isTRUE(config$data_quality$checks$nulls)) {
    rows_before <- nrow(df)
    df <- df %>% filter(!is.na(value))
    diff <- rows_before - nrow(df)
    metrics$missing_value_rows <- as.integer(diff)
    metrics$rejected_rows <- as.integer(metrics$rejected_rows + diff)
    metrics$discarded_rows <- as.integer(metrics$discarded_rows + diff)
    if (diff > 0) log_transformation("Data Quality", sprintf("Removed %s quality rows (NULLs)", format(diff, big.mark = ',')), emoji = "🧹", indent = 2)
  }
  
  metrics$transformed_rows <- as.integer(nrow(df))
  set_quality_metrics(df, metrics)
}

# -----------------------------------------
# ⚪ Build Silver dataset (MAIN FUNCTION: Indicators)
# -----------------------------------------
transform_data <- function(df, config) {
  
  log_step_start("Transformation: Indicators", emoji = "🔄", indent = 1)
  start_time <- Sys.time()
  
  if (nrow(df) == 0) {
    log_warn("{get_indent(2)}⚠️ No indicator rows received; transformation skipped.")
    return(df)
  }
  
  result <- df %>%
    clean_data() %>%
    apply_semantic_layer(config) %>%
    run_data_quality_checks(config)
  
  log_execution_time(start_time, context = "Transformation", indent = 2)
  
  return(result)
}



# -----------------------------------------
# 🟡 Build Gold dataset (MAIN FUNCTION: Indicators)
# -----------------------------------------
build_gold <- function(df) {
  
  log_step_start("Pivoting: Indicators", emoji = "🔀", indent = 1)
  start_time <- Sys.time()
  
  if (nrow(df) == 0) {
    log_warn("{get_indent(2)}⚠️ No indicator rows received; pivot skipped.")
    return(df)
  }
  
  log_transformation("Reshaping", "Long-to-Wide conversion (Pivot)", indent = 2)
  log_subtask("Index keys: country_code, country, year", emoji = "🔑", indent = 2)
  log_subtask("Pivoted columns: indicator names", emoji = "📊", indent = 2)
  log_subtask("Values: Aggregated using mean(value)", emoji = "🧮", indent = 2)
  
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