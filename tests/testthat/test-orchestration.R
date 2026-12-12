test_that("layer selection rejects empty, invalid, and disabled layers", {
  config <- list(layers = list(
    bronze = list(enabled = TRUE),
    silver = list(enabled = TRUE),
    gold = list(enabled = FALSE)
  ))

  expect_equal(resolve_selected_layers(config, c("silver", "bronze")), c("bronze", "silver"))
  expect_error(resolve_selected_layers(config, character()), "At least one")
  expect_error(resolve_selected_layers(config, "invalid"), "Invalid layers")
  expect_error(resolve_selected_layers(config, "gold"), "disabled")
})

test_that("default layer selection contains only enabled layers", {
  config <- list(layers = list(
    bronze = list(enabled = TRUE),
    silver = list(enabled = FALSE),
    gold = list(enabled = TRUE)
  ))

  expect_equal(resolve_selected_layers(config), c("bronze", "gold"))
})
