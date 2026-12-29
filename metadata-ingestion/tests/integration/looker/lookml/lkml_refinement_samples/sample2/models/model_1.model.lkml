connection: "db-connection"

include: "/views/orders.view"
include: "/views/customers.view"
include: "/views/events.view"
include: "/views/order_summary.view"
include: "/views/order_totals.view"
include: "/views/customer_orders_ndt.view"
include: "/views/audit_mixin.view"

# Placed before the include below, so events.layer.lkml wins (top-to-bottom order)
view: +events {
  sql_table_name: analytics.events_from_model ;;
}

# Refinements in LookML files that are not view files
include: "/refinements/orders.layer.lkml"
include: "/refinements/events.layer.lkml"
include: "/refinements/order_summary.lkml"

explore: orders {}

explore: customers {}

explore: events {}

explore: order_summary {}

explore: order_totals {}

explore: customer_orders_ndt {}

# Refinement in the model file itself
view: +customers {
  sql_table_name: @{analytics_schema}.customers ;;
}

# Placed after orders.layer.lkml, so the model refinement wins
view: +orders {
  sql_table_name: analytics.orders_final ;;
}
