library(dplyr)
library(stringr)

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
    filter(region != "NA" & region != "Aggregates") %>%
    mutate(
      longitude = as.numeric(longitude),
      latitude = as.numeric(latitude)
    )

  log_subtask(sprintf("Cleaned %d valid countries.", nrow(clean_meta)), emoji = "✨", indent = 2)
  log_execution_time(start_time, context = "Transformation", indent = 2)
  clean_meta
}

build_gold_metadata <- function(df) {
  log_step_start("Preparation: Country Metadata", emoji = "🏷️", indent = 1)
  start_time <- Sys.time()

  if (nrow(df) == 0) {
    log_warn("{get_indent(2)}⚠️ Received empty dataframe. Skipping Country Metadata preparation.")
    return(df)
  }

  log_transformation("Deduplication", "Ensuring uniqueness per country_code", indent = 2)
  log_subtask("Sorting dimensional table by region and country_name", indent = 2)

  gold_meta <- df %>%
    arrange(region, country_name) %>%
    distinct(country_code, .keep_all = TRUE)

  log_debug("{get_indent(2)}📐 Prepared dimension. Rows: {nrow(gold_meta)}.")
  log_execution_time(start_time, context = "Preparation", indent = 2)
  gold_meta
}
