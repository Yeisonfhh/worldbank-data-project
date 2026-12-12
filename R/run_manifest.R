# Execution manifest utilities
iso_timestamp <- function(value = Sys.time()) {
  format(as.POSIXct(value), "%Y-%m-%dT%H:%M:%OS6")
}

compute_pipeline_fingerprint <- function(root = getwd()) {
  root <- normalizePath(root, winslash = "/", mustWork = TRUE)
  files <- c(
    list.files(file.path(root, "R"), pattern = "\\.R$", recursive = TRUE, full.names = TRUE),
    list.files(file.path(root, "pipelines"), pattern = "\\.R$", recursive = TRUE, full.names = TRUE),
    file.path(root, "run_pipeline.R"),
    file.path(root, "renv.lock")
  )
  files <- sort(unique(files[file.exists(files)]))
  relative_paths <- substring(
    normalizePath(files, winslash = "/", mustWork = TRUE),
    nchar(root) + 2L
  )
  file_hashes <- unname(tools::md5sum(files))

  fingerprint_file <- tempfile()
  on.exit(unlink(fingerprint_file), add = TRUE)
  writeLines(paste(relative_paths, file_hashes, sep = "\t"), fingerprint_file, useBytes = TRUE)
  unname(tools::md5sum(fingerprint_file))
}

create_run_manifest <- function(config, config_path, selected_layers) {
  manifest_dir <- file.path("manifests")
  dir.create(manifest_dir, recursive = TRUE, showWarnings = FALSE)
  reconcile_running_manifests(manifest_dir)

  current_process <- ps::ps_handle(Sys.getpid())
  runtime_packages <- c(
    "arrow", "dplyr", "furrr", "future", "glue", "httr", "jsonlite",
    "knitr", "logger", "progressr", "ps", "purrr", "stringr", "tidyr", "yaml"
  )
  manifest <- list(
    run_id = config$runtime$run_id,
    status = "running",
    started_at = iso_timestamp(),
    started_at_epoch = as.numeric(Sys.time()),
    completed_at = NULL,
    project = config$project,
    config_path = normalizePath(config_path, winslash = "/", mustWork = TRUE),
    config_fingerprint = attr(config, "config_fingerprint"),
    code_fingerprint = compute_pipeline_fingerprint(),
    r_version = R.version.string,
    host = Sys.info()[["nodename"]],
    pid = as.integer(Sys.getpid()),
    process_started_at_epoch = as.numeric(ps::ps_create_time(current_process)),
    package_versions = as.list(stats::setNames(
      vapply(
        runtime_packages,
        function(package) as.character(utils::packageVersion(package)),
        character(1)
      ),
      runtime_packages
    )),
    selected_layers = as.character(selected_layers),
    stages = list(),
    outputs = list()
  )

  manifest_path <- file.path(
    manifest_dir,
    paste0(config$runtime$run_id, ".json")
  )
  lock_path <- paste0(manifest_path, ".lock")
  if (!dir.create(lock_path, showWarnings = FALSE)) {
    stop(glue::glue("Could not acquire run lock: {lock_path}"), call. = FALSE)
  }
  on.exit(if (dir.exists(lock_path)) unlink(lock_path, recursive = TRUE), add = TRUE)
  manifest$lock_path <- lock_path
  write_run_manifest_file(manifest, manifest_path)
  attr(manifest, "path") <- manifest_path
  attr(manifest, "lock_path") <- lock_path
  on.exit(NULL, add = FALSE)
  manifest
}

start_manifest_stage <- function(manifest, stage_name) {
  manifest$stages[[stage_name]] <- list(
    status = "running",
    started_at = iso_timestamp(),
    started_at_epoch = as.numeric(Sys.time()),
    completed_at = NULL
  )
  save_run_manifest(manifest)
  manifest
}

complete_manifest_stage <- function(manifest, stage_name, metrics = NULL) {
  stage <- manifest$stages[[stage_name]]
  stage$status <- "success"
  stage$completed_at <- iso_timestamp()
  stage$duration_seconds <- round(as.numeric(Sys.time()) - stage$started_at_epoch, 3)
  stage$started_at_epoch <- NULL
  if (!is.null(metrics)) {
    stage$metrics <- metrics
  }
  manifest$stages[[stage_name]] <- stage
  save_run_manifest(manifest)
  manifest
}

fail_manifest_stage <- function(manifest, stage_name, error) {
  stage <- if (stage_name %in% names(manifest$stages)) {
    manifest$stages[[stage_name]]
  } else {
    list(status = "failed")
  }
  stage$status <- "failed"
  stage$error <- as.character(error)
  stage$completed_at <- iso_timestamp()
  if (!is.null(stage$started_at_epoch)) {
    stage$duration_seconds <- round(as.numeric(Sys.time()) - stage$started_at_epoch, 3)
    stage$started_at_epoch <- NULL
  }
  manifest$stages[[stage_name]] <- stage
  manifest$status <- "failed"
  manifest$completed_at <- iso_timestamp()
  save_run_manifest(manifest)
  manifest
}

record_manifest_output <- function(manifest, layer, entity, path, row_count) {
  manifest$outputs[[length(manifest$outputs) + 1]] <- list(
    layer = layer,
    entity = entity,
    path = normalizePath(path, winslash = "/", mustWork = TRUE),
    row_count = as.integer(row_count),
    recorded_at = iso_timestamp()
  )
  save_run_manifest(manifest)
  manifest
}

finish_run_manifest <- function(manifest, status = "success") {
  manifest$status <- status
  manifest$completed_at <- iso_timestamp()
  manifest$duration_seconds <- round(as.numeric(Sys.time()) - manifest$started_at_epoch, 3)
  manifest$started_at_epoch <- NULL
  save_run_manifest(manifest)
  manifest
}

save_run_manifest <- function(manifest) {
  manifest_path <- attr(manifest, "path")
  if (is.null(manifest_path)) {
    stop("Run manifest has no output path.")
  }

  write_run_manifest_file(manifest, manifest_path)
  invisible(manifest_path)
}

write_run_manifest_file <- function(manifest, manifest_path) {
  manifest_dir <- dirname(manifest_path)
  staging_path <- tempfile(
    pattern = paste0(".", basename(manifest_path), ".staging-"),
    tmpdir = manifest_dir
  )
  backup_path <- tempfile(
    pattern = paste0(".", basename(manifest_path), ".backup-"),
    tmpdir = manifest_dir
  )
  on.exit(if (file.exists(staging_path)) unlink(staging_path), add = TRUE)

  jsonlite::write_json(
    manifest,
    staging_path,
    auto_unbox = TRUE,
    pretty = TRUE,
    null = "null"
  )

  backed_up <- FALSE
  if (file.exists(manifest_path)) {
    if (!file.rename(manifest_path, backup_path)) {
      stop(glue::glue("Could not preserve previous manifest: {manifest_path}"), call. = FALSE)
    }
    backed_up <- TRUE
  }

  if (!file.rename(staging_path, manifest_path)) {
    if (backed_up) file.rename(backup_path, manifest_path)
    stop(glue::glue("Could not publish manifest: {manifest_path}"), call. = FALSE)
  }
  if (backed_up && file.exists(backup_path)) unlink(backup_path)
  invisible(manifest_path)
}

release_run_lock <- function(manifest) {
  lock_path <- attr(manifest, "lock_path")
  if (!is.null(lock_path) && dir.exists(lock_path)) {
    unlink(lock_path, recursive = TRUE)
  }
  invisible(NULL)
}

reconcile_running_manifests <- function(manifest_dir) {
  if (!requireNamespace("ps", quietly = TRUE)) {
    stop("Package 'ps' is required to reconcile interrupted pipeline manifests.")
  }

  current_host <- Sys.info()[["nodename"]]
  backups <- list.files(manifest_dir, pattern = "\\.json\\.backup-", full.names = TRUE)
  for (backup_path in backups) {
    manifest_path <- sub("\\.backup-.*$", "", backup_path)
    if (!file.exists(manifest_path)) {
      file.rename(backup_path, manifest_path)
    } else {
      unlink(backup_path)
    }
  }
  files <- list.files(manifest_dir, pattern = "\\.json$", full.names = TRUE)
  for (manifest_path in files) {
    manifest <- tryCatch(
      jsonlite::read_json(manifest_path, simplifyVector = FALSE),
      error = function(e) NULL
    )
    if (is.null(manifest) || !identical(manifest$status, "running")) next
    if (!identical(manifest$host, current_host)) next

    process_is_alive <- FALSE
    if (!is.null(manifest$pid)) {
      process_handle <- tryCatch(
        ps::ps_handle(as.integer(manifest$pid)),
        error = function(e) NULL
      )
      process_is_alive <- !is.null(process_handle) &&
        isTRUE(tryCatch(ps::ps_is_running(process_handle), error = function(e) FALSE))
      if (process_is_alive && !is.null(manifest$process_started_at_epoch)) {
        process_started_at <- tryCatch(
          as.numeric(ps::ps_create_time(process_handle)),
          error = function(e) NA_real_
        )
        process_is_alive <- is.finite(process_started_at) &&
          abs(process_started_at - as.numeric(manifest$process_started_at_epoch)) < 1
      }
    }

    lock_is_active <- !is.null(manifest$lock_path) && dir.exists(manifest$lock_path)
    if (lock_is_active && process_is_alive) next
    if (is.null(manifest$lock_path) && is.null(manifest$pid)) next

    manifest$status <- "interrupted"
    manifest$completed_at <- iso_timestamp()
    for (stage_name in names(manifest$stages)) {
      stage <- manifest$stages[[stage_name]]
      if (identical(stage$status, "running")) {
        stage$status <- "interrupted"
        stage$completed_at <- manifest$completed_at
        stage$error <- "Pipeline process is no longer running."
        manifest$stages[[stage_name]] <- stage
      }
    }
    attr(manifest, "path") <- manifest_path
    save_run_manifest(manifest)
    if (lock_is_active && !process_is_alive) {
      unlink(manifest$lock_path, recursive = TRUE)
    }
  }

  invisible(NULL)
}