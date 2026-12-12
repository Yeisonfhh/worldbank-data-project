test_that("partitioned save and manifest-based reload preserve a dataset", {
  temp_root <- tempfile("wb-pipeline-")
  dir.create(temp_root)
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)

  config <- list(
    storage = list(
      path = file.path(temp_root, "data"),
      format = "parquet",
      require_matching_manifest = TRUE,
      partitioning = list(enabled = FALSE, columns = c("year")),
      naming = list(convention = "{source}_{entity}_{timestamp}", timestamp_format = "%Y%m%d_%H%M%S")
    ),
    layers = list(
      silver = list(enabled = TRUE, entity = "worldbank", mode = "overwrite", save_as = "partitioned_dataset")
    )
  )

  df <- tibble::tibble(country_code = c("PER", "COL"), year = c(2020, 2021), value = c(1, 2))
  output_path <- save_layer(df, config, "silver", "test_dataset")

  expect_true(dir.exists(output_path))
  expect_true(length(list.files(output_path, recursive = TRUE, pattern = "\\.parquet$")) > 0)

  withr::with_dir(temp_root, {
    dir.create("manifests")
    attr(config, "config_fingerprint") <- "config-fingerprint-a"
    attr(config, "code_fingerprint") <- "code-fingerprint-a"
    jsonlite::write_json(
      list(
        status = "success",
        config_fingerprint = "config-fingerprint-a",
        code_fingerprint = "code-fingerprint-a",
        outputs = list(list(
          layer = "silver",
          entity = "test_dataset",
          path = normalizePath(output_path, winslash = "/", mustWork = TRUE)
        ))
      ),
      "manifests/run-success.json",
      auto_unbox = TRUE
    )

    loaded <- load_latest_layer(config, "silver", "test_dataset")
    expect_equal(loaded, df)

    attr(config, "code_fingerprint") <- "different-code"
    expect_error(
      load_latest_layer(config, "silver", "test_dataset"),
      "current configuration fingerprint and code fingerprint"
    )

    attr(config, "code_fingerprint") <- "code-fingerprint-a"
    attr(config, "config_fingerprint") <- "different-config"
    expect_error(
      load_latest_layer(config, "silver", "test_dataset"),
      "matches the current configuration fingerprint"
    )

    attr(config, "config_fingerprint") <- "config-fingerprint-a"
    jsonlite::write_json(
      list(
        status = "success",
        config_fingerprint = "config-fingerprint-a",
        outputs = list(list(
          layer = "silver",
          entity = "test_dataset",
          path = normalizePath(output_path, winslash = "/", mustWork = TRUE)
        ))
      ),
      "manifests/run-success.json",
      auto_unbox = TRUE
    )
    expect_equal(load_latest_layer(config, "silver", "test_dataset"), df)
  })
})

test_that("versioned filenames include the run ID once", {
  temp_root <- tempfile("wb-versioned-name-")
  dir.create(temp_root)
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)

  config <- list(
    storage = list(
      path = file.path(temp_root, "data"),
      format = "parquet",
      naming = list(
        convention = "{source}_{entity}_{run_id}",
        timestamp_format = "%Y%m%d_%H%M%S"
      )
    ),
    runtime = list(run_id = "run_20261212_113150_3ad823fc66c2"),
    layers = list(
      bronze = list(
        enabled = TRUE,
        entity = "worldbank",
        mode = "append",
        save_as = "versioned_file"
      )
    )
  )

  output_path <- save_layer(
    tibble::tibble(country_code = "PER", year = 2024L),
    config,
    "bronze",
    dataset_name = "country_metadata"
  )

  expect_identical(
    basename(output_path),
    "wdi_country_metadata_run_20261212_113150_3ad823fc66c2.parquet"
  )
})

test_that("legacy versioned filename templates still append the run ID", {
  temp_root <- tempfile("wb-legacy-versioned-name-")
  dir.create(temp_root)
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)

  config <- list(
    storage = list(
      path = file.path(temp_root, "data"),
      format = "parquet",
      naming = list(convention = "{source}_{entity}_{timestamp}")
    ),
    runtime = list(run_id = "run_20261212_113150_legacy"),
    layers = list(
      bronze = list(
        enabled = TRUE,
        entity = "worldbank",
        mode = "append",
        save_as = "versioned_file"
      )
    )
  )

  output_path <- save_layer(
    tibble::tibble(country_code = "PER", year = 2024L),
    config,
    "bronze",
    dataset_name = "country_metadata"
  )

  expect_match(
    basename(output_path),
    "^wdi_country_metadata_[0-9]{8}_[0-9]{6}_run_20261212_113150_legacy\\.parquet$"
  )
})

test_that("dataset locks prevent concurrent writes and recover dead local owners", {
  temp_root <- tempfile("wb-dataset-lock-")
  dir.create(temp_root)
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)
  target_path <- file.path(temp_root, "dataset")

  lock_path <- acquire_dataset_lock(target_path)
  expect_true(file.exists(file.path(lock_path, "owner.json")))
  expect_error(acquire_dataset_lock(target_path), "locked by another or unknown writer")
  release_dataset_lock(lock_path)

  dir.create(lock_path)
  jsonlite::write_json(
    list(
      host = Sys.info()[["nodename"]],
      pid = 2147483647L,
      process_started_at_epoch = 1
    ),
    file.path(lock_path, "owner.json"),
    auto_unbox = TRUE
  )
  reclaimed_lock <- acquire_dataset_lock(target_path)
  expect_true(file.exists(file.path(reclaimed_lock, "owner.json")))
  release_dataset_lock(reclaimed_lock)
})

test_that("dataset persistence rejects empty data and unsupported append mode", {
  temp_root <- tempfile("wb-dataset-validation-")
  dir.create(temp_root)
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)
  config <- list(
    storage = list(
      path = file.path(temp_root, "data"),
      format = "parquet",
      partitioning = list(enabled = FALSE, columns = character())
    ),
    layers = list(
      silver = list(enabled = TRUE, entity = "test", mode = "overwrite", save_as = "partitioned_dataset")
    )
  )

  expect_error(save_layer(tibble::tibble(), config, "silver"), "Refusing to persist an empty dataset")
  config$layers$silver$mode <- "append"
  expect_error(
    save_layer(tibble::tibble(value = 1), config, "silver"),
    "currently support only mode='overwrite'"
  )
})

test_that("dataset recovery restores the latest backup before replacement", {
  temp_root <- tempfile("wb-dataset-recovery-")
  dir.create(temp_root)
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)
  target_path <- file.path(temp_root, "dataset")
  backup_path <- file.path(temp_root, ".dataset.backup-interrupted")
  dir.create(backup_path)
  writeLines("previous data", file.path(backup_path, "marker.txt"))

  recover_directory_backup(target_path)

  expect_true(file.exists(file.path(target_path, "marker.txt")))
  expect_false(dir.exists(backup_path))
})

test_that("run manifest records stage duration and unique run ids", {
  temp_root <- tempfile("wb-manifest-")
  dir.create(temp_root)
  withr::with_dir(temp_root, {
    writeLines("project:\n  name: test\n", "config.yaml")
    config <- list(
      project = list(name = "test", version = "1.0", environment = "test", owner = "test"),
      runtime = list(run_id = generate_run_id())
    )
    manifest <- create_run_manifest(config, file.path(getwd(), "config.yaml"), c("bronze"))
    manifest <- start_manifest_stage(manifest, "bronze")
    manifest <- complete_manifest_stage(manifest, "bronze", list(extracted_rows = 10L))
    manifest <- finish_run_manifest(manifest, "success")
    expect_true(file.exists(attr(manifest, "path")))
    expect_true(is.finite(manifest$stages$bronze$duration_seconds))
    expect_true(nzchar(manifest$code_fingerprint))
    expect_match(manifest$run_id, "^run_[0-9]{8}_[0-9]{6}_[A-Za-z0-9]+$")
    expect_equal(manifest$package_versions$arrow, as.character(utils::packageVersion("arrow")))
  })
  unlink(temp_root, recursive = TRUE)

  expect_false(generate_run_id() == generate_run_id())
})

test_that("pipeline fingerprint changes when runtime source changes", {
  temp_root <- tempfile("wb-code-fingerprint-")
  dir.create(temp_root)
  dir.create(file.path(temp_root, "R"))
  on.exit(unlink(temp_root, recursive = TRUE), add = TRUE)
  source_file <- file.path(temp_root, "R", "pipeline.R")

  writeLines("value <- 1", source_file)
  original <- compute_pipeline_fingerprint(temp_root)
  writeLines("value <- 2", source_file)

  expect_false(identical(original, compute_pipeline_fingerprint(temp_root)))
})

test_that("manifests for dead local processes are reconciled as interrupted", {
  temp_root <- tempfile("wb-manifest-stale-")
  dir.create(temp_root)
  manifest_path <- file.path(temp_root, "run-stale.json")
  jsonlite::write_json(
    list(
      run_id = "run-stale",
      status = "running",
      host = Sys.info()[["nodename"]],
      pid = 2147483647L,
      process_started_at_epoch = 1,
      stages = list(bronze = list(status = "running"))
    ),
    manifest_path,
    auto_unbox = TRUE
  )

  reconcile_running_manifests(temp_root)
  result <- jsonlite::read_json(manifest_path, simplifyVector = FALSE)

  expect_equal(result$status, "interrupted")
  expect_equal(result$stages$bronze$status, "interrupted")
  unlink(temp_root, recursive = TRUE)
})
