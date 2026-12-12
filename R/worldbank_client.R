# World Bank HTTP client and response-contract handling
suppressPackageStartupMessages({
  library(httr)
  library(jsonlite)
  library(dplyr)
  library(glue)
})

parse_world_bank_page <- function(content_text, requested_page) {
  parsed <- tryCatch(
    fromJSON(content_text, flatten = TRUE),
    error = function(e) {
      stop(glue("Malformed JSON response: {e$message}"), call. = FALSE)
    }
  )

  if (!is.list(parsed) || length(parsed) != 2L || !is.list(parsed[[1]])) {
    stop("World Bank response did not contain pagination metadata and a data array.", call. = FALSE)
  }

  metadata <- parsed[[1]]
  required_fields <- c("page", "pages", "per_page", "total")
  missing_fields <- setdiff(required_fields, names(metadata))
  if (length(missing_fields) > 0) {
    stop(
      glue("World Bank response is missing pagination fields: {paste(missing_fields, collapse = ', ')}."),
      call. = FALSE
    )
  }

  pagination <- lapply(required_fields, function(field) {
    value <- suppressWarnings(as.integer(metadata[[field]][1]))
    if (length(value) != 1L || is.na(value) || value < 0L) {
      stop(glue("Invalid pagination field '{field}' in World Bank response."), call. = FALSE)
    }
    value
  })
  names(pagination) <- required_fields

  if (pagination$page != as.integer(requested_page)) {
    stop(
      glue("World Bank returned page {pagination$page} for requested page {requested_page}."),
      call. = FALSE
    )
  }

  data <- parsed[[2]]
  if (is.null(data) || length(data) == 0L) {
    data <- tibble()
  } else if (!inherits(data, "data.frame")) {
    stop("World Bank response data was not a tabular JSON array.", call. = FALSE)
  } else {
    data <- as_tibble(data)
  }

  if (pagination$page <= pagination$pages && pagination$total > 0L && nrow(data) == 0L) {
    stop(
      glue("World Bank page {pagination$page} was empty although metadata reports {pagination$total} rows."),
      call. = FALSE
    )
  }

  list(data = data, pagination = pagination)
}

fetch_page <- function(url, retries, timeout_sec, retry_backoff = 1, page = 1) {
  Sys.sleep(0.05)
  log_debug("{get_indent(2)}📡 Requesting URL: {url}")

  response <- tryCatch(
    RETRY(
      "GET",
      url,
      times = retries,
      terminate_on = c(400, 401, 403, 404, 413, 414),
      pause_base = retry_backoff,
      pause_min = 1,
      pause_cap = 8,
      timeout(timeout_sec)
    ),
    error = function(e) e
  )

  if (inherits(response, "error")) {
    stop(glue("HTTP request failed after retries: {response$message} | URL: {url}"))
  }

  http_status <- status_code(response)
  if (http_status != 200) {
    stop(glue("HTTP request failed with status {http_status} | URL: {url}"), call. = FALSE)
  }

  content_text <- content(response, as = "text", encoding = "UTF-8")
  tryCatch(
    parse_world_bank_page(content_text, requested_page = page),
    error = function(e) {
      stop(glue("{conditionMessage(e)} | URL: {url}"), call. = FALSE)
    }
  )
}

collect_paginated_data <- function(url_builder, api_config, context, fetch_fn = fetch_page) {
  request <- api_config$request
  first_page <- fetch_fn(
    url_builder(1L),
    request$retries,
    request$timeout,
    request$retry_backoff %||% 1,
    page = 1L
  )
  expected <- first_page$pagination
  page_count <- expected$pages
  if (page_count == 0L && expected$total == 0L) return(tibble())
  if (page_count < 1L) {
    stop(glue("{context}: API reported {expected$total} rows but no pages."), call. = FALSE)
  }

  page_results <- vector("list", page_count)
  page_results[[1L]] <- first_page$data

  if (page_count > 1L) {
    for (page in seq.int(2L, page_count)) {
      current <- fetch_fn(
        url_builder(page),
        request$retries,
        request$timeout,
        request$retry_backoff %||% 1,
        page = page
      )
      if (!identical(current$pagination$pages, expected$pages) ||
          !identical(current$pagination$total, expected$total)) {
        stop(glue("{context}: pagination metadata changed while fetching page {page}."), call. = FALSE)
      }
      if (expected$total > 0L && nrow(current$data) == 0L) {
        stop(glue("{context}: API returned an empty page {page} before pagination completed."), call. = FALSE)
      }
      page_results[[page]] <- current$data
    }
  }

  data <- bind_rows(page_results)
  if (nrow(data) != expected$total) {
    stop(
      glue("{context}: expected {expected$total} rows across {page_count} pages but received {nrow(data)}."),
      call. = FALSE
    )
  }
  data
}

get_all_countries <- function(api_config) {
  log_info("{get_indent(2)}🌐 Fetching country master list from World Bank API...")
  final_data <- collect_paginated_data(
    url_builder = function(page) {
      URLencode(glue(
        "{api_config$base_url}country?format={api_config$format}",
        "&per_page={api_config$request$per_page}&page={page}"
      ))
    },
    api_config = api_config,
    context = "Country metadata"
  )

  if (nrow(final_data) == 0L) {
    log_warn("{get_indent(2)}⚠️ No metadata fetched from the API.")
    return(final_data)
  }

  log_info("{get_indent(2)}📊 Retrieved {nrow(final_data)} country metadata records.")
  final_data
}

extract_country_indicator <- function(country_code, indicator_code, config) {
  api <- get_api_config(config)
  dr <- get_date_range(config)
  log_debug("{get_indent(2)}📡 Requesting country: {country_code} | indicator: {indicator_code}")

  collect_paginated_data(
    url_builder = function(page) {
      build_wb_url(
        base_url = api$base_url,
        country = country_code,
        indicator = indicator_code,
        start = dr$start,
        end = dr$end,
        format = api$format,
        per_page = api$request$per_page,
        page = page
      )
    },
    api_config = api,
    context = glue("{country_code}-{indicator_code}")
  )
}
