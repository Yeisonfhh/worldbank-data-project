test_that("country region filters select matching countries and exclude aggregates", {
  config <- list(scope = list(countries = list(
    mode = "all",
    filters = list(
      regions = "Latin America & Caribbean",
      exclude_aggregates = TRUE
    )
  )))
  countries <- tibble::tibble(
    id = c("PER", "BOL", "LCN", "USA"),
    region.value = c(
      "Latin America & Caribbean",
      "Latin America & Caribbean",
      "Aggregates",
      "North America"
    )
  )

  expect_equal(
    get_countries_from_config(config, countries),
    c("PER", "BOL")
  )
})

test_that("country region filters reject unknown regions and missing metadata", {
  config <- list(scope = list(countries = list(
    mode = "all",
    filters = list(regions = "Not a World Bank region")
  )))
  countries <- tibble::tibble(id = "PER", region.value = "Latin America & Caribbean")

  expect_error(
    get_countries_from_config(config, countries),
    "Unknown country region"
  )
  expect_error(
    get_countries_from_config(config, tibble::tibble(id = "PER")),
    "missing 'region.value'"
  )
})

test_that("region filter config is validated and scoped to all countries", {
  config <- list(
    project = list(),
    sources = list(),
    scope = list(
      countries = list(mode = "all", filters = list(regions = character())),
      indicators = list(mode = "custom")
    ),
    storage = list(format = "parquet"),
    mappings = list(),
    layers = list()
  )

  expect_silent(validate_config(config))

  config$scope$countries$filters$regions <- list("Latin America & Caribbean")
  expect_error(validate_config(config), "must be a character vector")

  config$scope$countries$filters$regions <- "Latin America & Caribbean"
  config$scope$countries$mode <- "custom"
  expect_error(validate_config(config), "supported only")

  config$scope$countries$mode <- "all"
  config$data_quality <- list(checks = list(ranges = TRUE))
  expect_error(validate_config(config), "ranges is not implemented")
})

test_that("the repository configuration loads with an empty region filter", {
  config <- withr::with_dir(
    project_root,
    load_config("config/config.yaml")
  )

  expect_identical(config$scope$countries$filters$regions, character())
})
