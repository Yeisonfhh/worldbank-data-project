test_that("log file names are unique within the same timestamp", {
  temp_root <- tempfile("wb-logs-")
  dir.create(temp_root)
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)

  config <- list(
    logging = list(
      path = temp_root,
      naming = list(
        file_prefix = "pipeline",
        timestamp_format = "%Y%m%d_%H%M%S"
      )
    )
  )

  first <- build_log_file_path(config)
  file.create(first)
  second <- build_log_file_path(config)

  expect_false(first == second)
  expect_true(file.exists(first))
  expect_false(file.exists(second))
})

test_that("log retention removes the oldest files only", {
  temp_root <- tempfile("wb-logs-retention-")
  dir.create(temp_root)
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)

  files <- file.path(temp_root, c("old.log", "middle.log", "new.log"))
  file.create(files)
  Sys.setFileTime(files[[1]], Sys.time() - 30)
  Sys.setFileTime(files[[2]], Sys.time() - 20)
  Sys.setFileTime(files[[3]], Sys.time() - 10)

  prune_log_files(temp_root, 2)

  expect_false(file.exists(files[[1]]))
  expect_true(all(file.exists(files[2:3])))
})

test_that("log levels and context are validated and applied", {
  expect_error(normalize_log_level("verbose"), "Invalid logging level")
  expect_equal(normalize_log_level(" warn "), "WARN")

  set_log_context(stage = "bronze")
  expect_identical(get_log_context_value("stage"), "bronze")
  expect_identical(build_clean_tag("country_metadata", "bronze"), "Country Metadata")
  expect_identical(build_clean_tag("indicators", "silver"), "Indicators Silver")
  clear_log_context()
})

test_that("log message sanitization preserves visual markers and normalizes line breaks", {
  expect_identical(
    sanitize_log_message("  📥 Extraction:\nIndicators\t"),
    "  📥 Extraction: Indicators "
  )
  expect_identical(sanitize_log_message("⏱️ Task completed"), "⏱️ Task completed")
})
