view: order_totals {
  derived_table: {
    sql: SELECT customer_id, COUNT(*) AS order_count FROM public.orders GROUP BY 1 ;;
  }

  dimension: customer_id {
    type: number
    sql: ${TABLE}."customer_id" ;;
  }

  dimension: order_count {
    type: number
    sql: ${TABLE}."order_count" ;;
  }
}
