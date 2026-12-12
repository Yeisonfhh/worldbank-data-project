# =========================================
# 📝 LOGGING MODULE
# =========================================

library(logger)

.log_context <- new.env(parent = emptyenv())
.log_context$stage <- "startup"

normalize_log_level <- function(level) {
  normalized <- toupper(trimws(as.character(level %||% "INFO")))
  if (!normalized %in% c("TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL")) {
    stop("Invalid logging level. Use TRACE, DEBUG, INFO, WARN, ERROR, or FATAL.")
  }
  normalized
}

sanitize_log_message <- function(message) {
  message <- enc2utf8(as.character(message))
  message <- gsub("\r", " ", message, fixed = TRUE)
  message <- gsub("\n", " ", message, fixed = TRUE)
  gsub("\t", " ", message, fixed = TRUE)
}

get_log_context_value <- function(name) {
  value <- get(name, envir = .log_context, inherits = FALSE)
  if (is.null(value) || !nzchar(as.character(value))) "startup" else as.character(value)
}

set_log_context <- function(stage = NULL) {
  if (!is.null(stage)) .log_context$stage <- as.character(stage)
  invisible(.log_context)
}

clear_log_context <- function() {
  set_log_context(stage = "startup")
  invisible(.log_context)
}

# -----------------------------------------
# 🎨 Visual Hierarchy Helper
# -----------------------------------------
# Generates spaces based on the indentation level
get_indent <- function(indent = 0) {
  paste(rep("  ", indent), collapse = "")
}

# -----------------------------------------
# 🕒 Generate log file path
# -----------------------------------------
build_log_file_path <- function(config) {
  
  ts_format <- config$logging$naming$timestamp_format %||% "%Y%m%d_%H%M%S"
  timestamp <- format(Sys.time(), ts_format)
  prefix <- config$logging$naming$file_prefix %||% "pipeline"
  log_dir <- config$logging$path %||% "logs"

  if (!dir.exists(log_dir)) {
    dir.create(log_dir, recursive = TRUE, showWarnings = FALSE)
  }

  file_name <- paste0(prefix, "_", timestamp, ".log")
  log_file <- file.path(log_dir, file_name)
  counter <- 1L
  while (file.exists(log_file)) {
    counter <- counter + 1L
    log_file <- file.path(log_dir, paste0(prefix, "_", timestamp, "_", counter, ".log"))
  }
  log_file
}

prune_log_files <- function(log_dir, max_files) {
  max_files <- suppressWarnings(as.integer(max_files))
  if (!is.finite(max_files) || max_files < 1L || !dir.exists(log_dir)) return(invisible(FALSE))
  files <- list.files(log_dir, pattern = "\\.log$", full.names = TRUE)
  if (length(files) <= max_files) return(invisible(FALSE))
  file_info <- file.info(files)
  oldest <- rownames(file_info)[order(file_info$mtime, decreasing = FALSE)]
  unlink(head(oldest, length(files) - max_files), force = TRUE)
  invisible(TRUE)
}

# -----------------------------------------
# 🚀 Initialize logger
# -----------------------------------------
init_logger <- function(config) {
  log_file <- build_log_file_path(config)
  console_level <- normalize_log_level(config$logging$level %||% "INFO")
  file_level <- normalize_log_level(config$logging$file_level %||% "DEBUG")

  compact_layout <- layout_glue_generator(
    "{format(time, '%Y-%m-%d %H:%M:%OS3%z')} [{sprintf('%-5s', toupper(as.character(level)))}] [{toupper(get_log_context_value('stage'))}] {sanitize_log_message(msg)}"
  )

  log_appender(appender_console, index = 1)
  log_appender(appender_file(log_file), index = 2)
  log_layout(compact_layout, index = 1)
  log_layout(compact_layout, index = 2)
  log_threshold(console_level, index = 1)
  log_threshold(file_level, index = 2)

  prune_log_files(
    config$logging$path %||% "logs",
    config$logging$retention$max_files %||% 30
  )

  invisible(log_file)
}

# =========================================
# 📊 METRICS & EXECUTION HELPERS
# =========================================

# -----------------------------------------
# 🔢 Log Data Volume
# -----------------------------------------
log_rows_extracted <- function(n_rows, context = NULL, entity = NULL, indent = 0) {
  
  tag <- if (!is.null(entity)) entity else if (!is.null(context)) context else "Dataset"
  tag <- gsub("_", " ", tag) 
  
  formatted_rows <- format(n_rows, big.mark = ",")
  log_info("{get_indent(indent)}📊 Processed {formatted_rows} rows for {tag}.")
}

# -----------------------------------------
# ⏱️ Log Execution Time
# -----------------------------------------
log_execution_time <- function(start_time, context = "Task", entity = NULL, indent = 0) {
  
  end_time <- Sys.time()
  elapsed_time <- difftime(end_time, start_time, units = "secs")
  formatted_time <- format(round(as.numeric(elapsed_time), 2), nsmall = 2)
  
  if (identical(context, "Layer") && is.null(entity)) {
    log_info("{get_indent(indent)}⏱️ Completed in {formatted_time}s.")
  } else {
    tag <- if (context == "Total" && is.null(entity)) "Pipeline Total" else if (!is.null(entity)) entity else context
    tag <- gsub("_", " ", tag)
    log_info("{get_indent(indent)}⏱️ Task '{tag}' completed in {formatted_time}s.")
  }
}

# =========================================
# 🛠️ PIPELINE STEP HELPERS
# =========================================

# -----------------------------------------
# ➖ Log Separator
# -----------------------------------------
log_separator <- function(indent = 0) {
  log_info("{get_indent(indent)}==================================================")
}

# -----------------------------------------
# ▶️ Log Step Start
# -----------------------------------------
log_step_start <- function(step_name, emoji = "▶️", indent = 0) {
  clean_step <- gsub("\\.+$", "", step_name)
  log_info("{get_indent(indent)}{emoji} {clean_step}")
}

# -----------------------------------------
# ✅ Log Step Success
# -----------------------------------------
log_step_success <- function(step_name, indent = 0) {
  clean_step <- gsub("(?i)\\s*COMPLETED\\.?$", "", step_name)
  log_info("{get_indent(indent)}✅ {clean_step} completed successfully.")
}

# -----------------------------------------
# ❌ Log Step Error
# -----------------------------------------
log_step_error <- function(step_name, error_message, indent = 0) {
  log_error("{get_indent(indent)}❌ {step_name} failed: {error_message}")
}

# =========================================
# ✨ NUEVAS FUNCIONES PARA SILVER Y GOLD
# =========================================

# -----------------------------------------
# ✨ Log Internal Processing (Sub-tasks)
# -----------------------------------------
log_subtask <- function(message, emoji = "🔹", indent = 2) {
  log_info("{get_indent(indent)}{emoji} {message}")
}

# -----------------------------------------
# 💾 Log Storage Detail
# -----------------------------------------
log_save_details <- function(type, folder, emoji = "📦", indent = 2) {
  log_info("{get_indent(indent)}{emoji} Archive: {type} saved in {folder}")
}

# -----------------------------------------
# 🛠️ Log Transformation Detail
# -----------------------------------------
log_transformation <- function(action, detail, emoji = "🛠️", indent = 2) {
  log_info("{get_indent(indent)}{emoji} {action}: {detail}")
}