include: "/views/order_summary.view"
include: "/views/order_totals.view"
include: "/views/customer_orders_ndt.view"

view: +order_summary {
  derived_table: {
    sql: SELECT customer_id, SUM(amount_usd) AS total_amount FROM analytics.orders GROUP BY 1 ;;
  }
}

view: +order_totals {
  derived_table: {
    persist_for: "24 hours"
  }
}

view: +customer_orders_ndt {
  derived_table: {
    persist_for: "24 hours"
  }
}
