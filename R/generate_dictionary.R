# ==================================================
# 📚✨ AUTOMATED DATA DICTIONARY GENERATOR ✨📚
# ==================================================
# 🤖 This script dynamically reads the config.yaml 
# 🏗️ Extracts the semantic mappings (Bronze to Gold)
# 📝 And automatically renders a sleek Markdown dictionary!
# ==================================================

library(yaml)
library(dplyr)
library(purrr)
library(knitr)
library(glue) # Para la interpolación de texto en los logs

generate_data_dictionary <- function(config_path = "config/config.yaml", 
                                     output_path = "docs/data_dictionary.md") {
  
  log_info("🔍 Loading configuration from: {config_path}")
  
  # 📂 1. Load the YAML configuration
  config <- yaml::read_yaml(config_path)
  
  # 🚨 2. Extract mappings & validate
  if (is.null(config$mappings$indicators)) {
    log_error("💥 Critical error: No 'mappings' section found in config.yaml!")
    stop("Halting dictionary generation.")
  }
  
  indicator_list <- config$mappings$indicators
  
  # 🔄 3. Flatten the nested YAML into a clean DataFrame
  log_info("🧬 Parsing nested YAML structure...")
  dict_df <- purrr::imap_dfr(indicator_list, function(metadata, col_name) {
    tibble(
      `✨ Target Variable (Gold)` = col_name,
      `🏷️ Category` = toupper(metadata$category),
      `📝 Description` = metadata$description,
      `📏 Unit` = metadata$unit,
      `📡 API Source Code` = metadata$code
    )
  })
  
  # 🔠 4. Sort alphabetically by Category and then by Variable
  dict_df <- dict_df %>%
    arrange(`🏷️ Category`, `✨ Target Variable (Gold)`)
  
  # 🎨 5. Render as an elegant Markdown table
  log_info("📊 Generating Markdown table...")
  md_table <- knitr::kable(dict_df, format = "markdown")
  
  # 📜 6. Compile the final Markdown document content
  doc_content <- c(
    "# 📖 Data Dictionary: World Bank Pipeline 🌍\n",
    "> 🤖 **AUTO-GENERATED DOCUMENT**",
    "> *This dictionary is dynamically built from the `config.yaml` file. It represents the finalized semantic structure of the **🥇 Gold Layer**.*\n",
    md_table,
    paste0("\n⏱️ *Last synchronized on: ", format(Sys.time(), "%Y-%m-%d %H:%M:%S"), "*")
  )
  
  # 💾 7. Create output directory if it doesn't exist and save the file
  dir.create(dirname(output_path), showWarnings = FALSE, recursive = TRUE)
  writeLines(doc_content, output_path)
  
  log_info("✅ Data dictionary forged successfully at: {output_path}")
  
  return(invisible(dict_df))
}