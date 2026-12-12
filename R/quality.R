# Quality metric helpers
quality_empty_metrics <- function() {
  list(
    extracted_rows = 0L,
    transformed_rows = 0L,
    discarded_rows = 0L,
    rejected_rows = 0L,
    duplicate_rows = 0L,
    duplicate_key_rows = 0L,
    missing_value_rows = 0L,
    missing_key_rows = 0L,
    unmatched_mapping_rows = 0L
  )
}

set_quality_metrics <- function(df, metrics) {
  attr(df, "quality_metrics") <- metrics
  df
}

get_quality_metrics <- function(df) {
  metrics <- attr(df, "quality_metrics")
  if (is.null(metrics)) quality_empty_metrics() else metrics
}

merge_quality_metrics <- function(current, updates) {
  for (name in names(updates)) {
    current_value <- if (is.null(current[[name]])) 0L else as.integer(current[[name]])
    current[[name]] <- current_value + as.integer(updates[[name]])
  }
  current
}