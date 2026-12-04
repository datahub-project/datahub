view: order_items {
  sql_table_name: analytics.order_items ;;

  dimension: order_id {
    type: number
  }

  dimension: store_id {
    type: number
  }

  dimension: quantity {
    type: number
  }

  measure: total_quantity {
    type: sum
    sql: ${quantity} ;;
    tags: ["datahub_metric"]
  }
}
