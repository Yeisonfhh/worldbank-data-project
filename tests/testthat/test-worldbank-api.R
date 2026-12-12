test_that("World Bank page parsing validates pagination metadata", {
  page <- parse_world_bank_page(
    '[{"page":1,"pages":2,"per_page":1,"total":2},[{"date":"2024","value":12}]]',
    requested_page = 1
  )

  expect_equal(page$pagination$pages, 2L)
  expect_equal(page$pagination$total, 2L)
  expect_equal(nrow(page$data), 1L)
  expect_error(
    parse_world_bank_page('[{"page":2,"pages":2,"per_page":1,"total":2},[]]', 2),
    "was empty"
  )
  expect_error(
    parse_world_bank_page('[{"page":1,"pages":1},[]]', 1),
    "missing pagination fields"
  )
})

test_that("pagination fetches declared pages and checks the declared row count", {
  requested_pages <- integer()
  mock_fetch <- function(url, retries, timeout_sec, retry_backoff, page) {
    requested_pages <<- c(requested_pages, page)
    list(
      data = tibble::tibble(value = page),
      pagination = list(page = page, pages = 2L, per_page = 1L, total = 2L)
    )
  }
  api_config <- list(request = list(retries = 2, timeout = 5, retry_backoff = 1))

  result <- collect_paginated_data(
    url_builder = function(page) paste0("fixture/", page),
    api_config = api_config,
    context = "fixture",
    fetch_fn = mock_fetch
  )

  expect_equal(requested_pages, c(1L, 2L))
  expect_equal(result$value, c(1L, 2L))
})

test_that("pagination fails rather than accepting an incomplete response", {
  mock_fetch <- function(url, retries, timeout_sec, retry_backoff, page) {
    list(
      data = if (page == 1L) tibble::tibble(value = 1L) else tibble::tibble(),
      pagination = list(page = page, pages = 2L, per_page = 1L, total = 2L)
    )
  }
  api_config <- list(request = list(retries = 2, timeout = 5, retry_backoff = 1))

  expect_error(
    collect_paginated_data(
      url_builder = function(page) paste0("fixture/", page),
      api_config = api_config,
      context = "fixture",
      fetch_fn = mock_fetch
    ),
    "empty page"
  )
})

test_that("oversized batch requests are retried with smaller country groups", {
  requested_batches <- character()
  mock_fetch <- function(country_code, indicator_code, config) {
    requested_batches <<- c(requested_batches, country_code)
    countries <- strsplit(country_code, ";", fixed = TRUE)[[1]]
    if (length(countries) > 2L) {
      stop("HTTP request failed with status 414")
    }
    tibble::tibble(country = countries, indicator = indicator_code)
  }

  result <- fetch_indicator_chunk_with_fallback(
    c("AAA", "BBB", "CCC", "DDD"),
    "TEST.INDICATOR",
    config = list(),
    fetch_fn = mock_fetch
  )

  expect_equal(requested_batches, c("AAA;BBB;CCC;DDD", "AAA;BBB", "CCC;DDD"))
  expect_equal(result$country, c("AAA", "BBB", "CCC", "DDD"))
  expect_equal(result$indicator, rep("TEST.INDICATOR", 4))
})

test_that("gateway failures retry through smaller country groups", {
  requested_batches <- character()
  mock_fetch <- function(country_code, indicator_code, config) {
    requested_batches <<- c(requested_batches, country_code)
    countries <- strsplit(country_code, ";", fixed = TRUE)[[1]]
    if (length(countries) > 2L) {
      stop("HTTP request failed with status 502")
    }
    tibble::tibble(country = countries, indicator = indicator_code)
  }

  result <- fetch_indicator_chunk_with_fallback(
    c("AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "HHH"),
    "TEST.INDICATOR",
    config = list(),
    fetch_fn = mock_fetch
  )

  expect_equal(
    requested_batches,
    c("AAA;BBB;CCC;DDD;EEE;FFF;GGG;HHH", "AAA;BBB;CCC;DDD", "AAA;BBB", "CCC;DDD",
      "EEE;FFF;GGG;HHH", "EEE;FFF", "GGG;HHH")
  )
  expect_equal(result$country, c("AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "HHH"))
})

test_that("transient batch splitting has a bounded depth", {
  requested_batches <- character()
  countries <- sprintf("C%02d", 1:64)
  expect_error(
    fetch_indicator_chunk_with_fallback(
      countries,
      "TEST.INDICATOR",
      config = list(),
      fetch_fn = function(country_code, indicator_code, config) {
        requested_batches <<- c(requested_batches, country_code)
        stop("HTTP request failed with status 502")
      }
    ),
    "status 502"
  )

  expect_length(requested_batches, 6L)
  expect_equal(lengths(strsplit(requested_batches, ";", fixed = TRUE)), c(64L, 32L, 16L, 8L, 4L, 2L))

  requested_batches <- character()
  expect_error(
    fetch_indicator_chunk_with_fallback(
      c("AAA", "BBB", "CCC", "DDD"),
      "TEST.INDICATOR",
      config = list(),
      fetch_fn = function(country_code, indicator_code, config) {
        requested_batches <<- c(requested_batches, country_code)
        stop("HTTP request failed with status 502")
      }
    ),
    "status 502"
  )
  expect_equal(requested_batches, c("AAA;BBB;CCC;DDD", "AAA;BBB", "AAA"))
})

test_that("auto retry config controls transient fallback but not oversized requests", {
  requested_batches <- character()
  config <- list(features = list(auto_retry_failed_chunks = FALSE))
  mock_transient_failure <- function(country_code, indicator_code, config) {
    requested_batches <<- c(requested_batches, country_code)
    stop("HTTP request failed with status 502")
  }

  expect_error(
    fetch_indicator_chunk_with_fallback(
      c("AAA", "BBB"),
      "TEST.INDICATOR",
      config,
      fetch_fn = mock_transient_failure
    ),
    "status 502"
  )
  expect_equal(requested_batches, "AAA;BBB")

  result <- fetch_indicator_chunk_with_fallback(
    c("AAA", "BBB"),
    "TEST.INDICATOR",
    config,
    fetch_fn = function(country_code, indicator_code, config) {
      countries <- strsplit(country_code, ";", fixed = TRUE)[[1]]
      if (length(countries) > 1L) stop("HTTP request failed with status 414")
      tibble::tibble(country = countries, indicator = indicator_code)
    }
  )

  expect_equal(result$country, c("AAA", "BBB"))
})

test_that("429 responses are not amplified by batch splitting", {
  calls <- 0L
  mock_fetch <- function(country_code, indicator_code, config) {
    calls <<- calls + 1L
    stop("HTTP request failed with status 429")
  }

  expect_error(
    fetch_indicator_chunk_with_fallback(c("AAA", "BBB"), "TEST.INDICATOR", list(), mock_fetch),
    "status 429"
  )
  expect_equal(calls, 1L)

  expect_error(
    fetch_indicator_chunk_with_fallback("AAA", "TEST.INDICATOR", list(), function(...) {
      stop("HTTP request failed with status 414")
    }),
    "status 414"
  )
})

test_that("oversized batch fallback logging works in parallel workers", {
  previous_plan <- future::plan()
  on.exit(future::plan(previous_plan), add = TRUE)
  future::plan(future::multisession, workers = 1)

  mock_fetch <- function(country_code, indicator_code, config) {
    countries <- strsplit(country_code, ";", fixed = TRUE)[[1]]
    if (length(countries) > 1L) {
      stop("HTTP request failed with status 414")
    }
    tibble::tibble(country = countries, indicator = indicator_code)
  }

  result <- progressr::with_progress({
    p <- progressr::progressor(steps = 2L)
    furrr::future_map(
      list(c("AAA", "BBB")),
      function(countries) {
        p(message = "Requesting test indicator")
        retry_events <- new.env(parent = emptyenv())
        retry_events$messages <- character()
        result <- fetch_indicator_chunk_with_fallback(
          countries,
          "TEST.INDICATOR",
          config = list(),
          fetch_fn = mock_fetch,
          retry_events = retry_events
        )
        p(message = "Completed test indicator")
        attr(result, "retry_messages") <- retry_events$messages
        result
      },
      .options = furrr::furrr_options(seed = TRUE, conditions = "condition")
    )
  })

  expect_equal(result[[1]]$country, c("AAA", "BBB"))
  expect_length(attr(result[[1]], "retry_messages"), 1L)
  expect_match(attr(result[[1]], "retry_messages")[[1]], "status 414")
})
