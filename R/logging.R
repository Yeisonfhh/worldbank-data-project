# =========================================
# 📝 LOGGING MODULE (DUAL MODE)
# =========================================
# Responsibilities:
# - Initialize dual logger: Console (Dynamic) + File (DEBUG)
# - Generate timestamped log files
# - Provide helper functions for specific metrics and steps
# =========================================

library(logger)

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
  
  file_name <- paste0(
    config$logging$naming$file_prefix %||% "pipeline",
    "_",
    timestamp,
    ".log"
  )
  
  log_dir <- config$logging$path %||% "logs"
  
  # Ensure the logs directory exists
  if (!dir.exists(log_dir)) {
    dir.create(log_dir, recursive = TRUE, showWarnings = FALSE)
  }
  
  return(file.path(log_dir, file_name))
}

# -----------------------------------------
# 🚀 Initialize logger (TRUE DUAL MODE)
# -----------------------------------------
init_logger <- function(config) {
  
  log_file <- build_log_file_path(config)
  
  # 1️⃣ DEFINIR EL DISEÑO LIMPIO Y ALINEADO (\n al final evita textos pegados)
  custom_layout <- layout_glue_generator("{format(time, '%Y-%m-%d %H:%M:%S')} [{sprintf('%-5s', as.character(level))}] {msg}\n")
  
  # ---------------------------------------------------------
  # 🎯 DUAL APPENDER SETUP
  # ---------------------------------------------------------
  # 2️⃣ CREAR LOS CANALES PRIMERO
  log_appender(appender_console, index = 1)
  log_appender(appender_file(log_file), index = 2)
  
  # 3️⃣ APLICAR EL DISEÑO A AMBOS CANALES
  log_layout(custom_layout, index = 1)
  log_layout(custom_layout, index = 2)
  
  # 4️⃣ DEFINIR EL UMBRAL DE DETALLE
  console_level <- config$logging$level %||% "INFO"
  
  log_threshold(console_level, index = 1) # Canal 1 (Consola) dinámico
  log_threshold("DEBUG", index = 2)       # Canal 2 (Archivo) SIEMPRE en DEBUG
  
  # 5️⃣ MENSAJES INICIALES REFINADOS
  log_info("🛠️ Initialized logger (Dual mode: Console={console_level}, File=DEBUG)")
  log_info("📄 Saving verbose logs to: {log_file}")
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
  
  tag <- if (context == "Total" && is.null(entity)) "Pipeline Total" else if (!is.null(entity)) entity else context
  tag <- gsub("_", " ", tag)
  
  log_info("{get_indent(indent)}⏱️ Task '{tag}' completed in {formatted_time}s.")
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
  log_error("{get_indent(indent)}❌ ERROR: {step_name} failed. Details: {error_message}")
}

# =========================================
# ✨ NUEVAS FUNCIONES PARA SILVER Y GOLD
# =========================================

# -----------------------------------------
# ✨ Log Internal Processing (Sub-tasks)
# -----------------------------------------
log_subtask <- function(message, emoji = "💎", indent = 2) {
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