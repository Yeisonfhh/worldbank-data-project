test_that("split_into_chunks validates and splits vectors", {
  expect_equal(length(split_into_chunks(letters, 10)), 3)
  expect_error(split_into_chunks(letters, 0), "greater than 0")
})

test_that("build_wb_url creates a valid World Bank endpoint", {
  url <- build_wb_url(
    "https://api.worldbank.org/v2/",
    "PER",
    "NY.GDP.MKTP.CD",
    2000,
    2024,
    "json",
    1000,
    2
  )
  expect_match(url, "country/PER/indicator/NY.GDP.MKTP.CD")
  expect_match(url, "[?]date=2000:2024")
  expect_match(url, "page=2")
})

test_that("dynamic country chunks respect the configured request maximum", {
  exec <- list(
    chunking_enabled = TRUE,
    chunk_size = 10L,
    dynamic_mode = TRUE,
    parallel_enabled = TRUE,
    workers = 3L
  )

  chunks <- split_countries_for_requests(sprintf("C%03d", 1:217), exec)

  expect_length(chunks, 22)
  expect_lte(max(lengths(chunks)), 10)
  expect_equal(unname(lengths(chunks)[1:3]), c(10, 10, 10))
})

test_that("dynamic country chunks restore the four-worker extraction shape", {
  exec <- list(
    chunking_enabled = TRUE,
    chunk_size = 55L,
    dynamic_mode = TRUE,
    parallel_enabled = TRUE,
    workers = 4L
  )

  chunks <- split_countries_for_requests(sprintf("C%03d", 1:217), exec)

  expect_length(chunks, 4L)
  expect_equal(unname(lengths(chunks)), c(55L, 55L, 55L, 52L))
})
