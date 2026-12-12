test_that("clean_data separates missing keys and records quality", {
  raw <- tibble::tibble(
    countryiso3code = c("PER", NA),
    country.value = c("Peru", "Missing"),
    indicator.id = c("NY.GDP.MKTP.CD", "NY.GDP.MKTP.CD"),
    indicator.value = c("GDP", "GDP"),
    date = c("2020", "2021"),
    value = c("100", "200"),
    source = c("worldbank", "worldbank"),
    extracted_at = rep(Sys.time(), 2),
    run_id = c("run-a", "run-a")
  )

  clean <- clean_data(raw)
  metrics <- get_quality_metrics(clean)

  expect_equal(nrow(clean), 1)
  expect_equal(metrics$missing_key_rows, 1)
  expect_equal(metrics$discarded_rows, 1)
})

test_that("build_gold pivots indicators to one row per country-year", {
  silver <- tibble::tibble(
    country_code = c("PER", "PER"),
    country = c("Peru", "Peru"),
    year = c(2020, 2020),
    indicator = c("gdp", "population"),
    value = c(100, 33)
  )

  gold <- build_gold(silver)
  expect_equal(nrow(gold), 1)
  expect_equal(gold$gdp, 100)
  expect_equal(gold$population, 33)
})

test_that("country metadata transformations preserve their output contract", {
  raw_metadata <- tibble::tibble(
    id = c("PER", "LCN"),
    name = c("Peru", "Latin America & Caribbean"),
    region.value = c("Latin America & Caribbean", "Aggregates"),
    incomelevel.value = c("Upper middle income", "Aggregates"),
    capitalcity = c("Lima", ""),
    longitude = c("-77.0", NA_character_),
    latitude = c("-12.0", NA_character_)
  )

  silver <- clean_country_metadata(raw_metadata)
  gold <- build_gold_metadata(silver)

  expect_equal(silver$country_code, "PER")
  expect_equal(silver$longitude, -77)
  expect_equal(gold$country_name, "Peru")
})

test_that("quality metrics track duplicate business keys", {
  df <- tibble::tibble(
    source = "worldbank",
    countryiso3code = c("PER", "PER"),
    country.value = c("Peru", "Peru"),
    indicator.id = c("NY.GDP.MKTP.CD", "NY.GDP.MKTP.CD"),
    indicator.value = c("GDP", "GDP"),
    date = c("2020", "2020"),
    value = c("10", "10"),
    extracted_at = as.POSIXct(c("2026-01-01", "2026-01-02"), tz = "UTC"),
    run_id = c("run-a", "run-a")
  )
  config <- list(
    data_quality = list(enabled = TRUE, checks = list(duplicates = TRUE, nulls = TRUE)),
    mappings = list(indicators = list(gdp = list(
      code = "NY.GDP.MKTP.CD",
      description = "GDP",
      unit = "USD",
      category = "economy"
    )))
  )

  result <- transform_data(df, config)
  metrics <- get_quality_metrics(result)

  expect_equal(metrics$duplicate_key_rows, 1L)
  expect_equal(metrics$duplicate_rows, 0L)
})
