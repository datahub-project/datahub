view: orders {
  sql_table_name: analytics.orders ;;

  dimension: id {
    primary_key: yes
    hidden: yes
    type: number
    sql: ${TABLE}.id ;;
  }

  dimension: customer_id {
    hidden: yes
    type: number
    sql: ${TABLE}.customer_id ;;
  }

  dimension: buyer_id {
    type: number
    sql: ${TABLE}.buyer_id ;;
  }

  dimension: store_id {
    type: number
    sql: ${TABLE}.store_id ;;
  }

  dimension: status {
    description: "Order status"
    type: string
    sql: ${TABLE}.status ;;
  }

  dimension: amount {
    type: number
    sql: ${TABLE}.amount_cents / 100.0 ;;
  }

  dimension: promo_code {
    type: string
  }

  dimension_group: created {
    type: time
    timeframes: [date, week, month]
    sql: ${TABLE}.created_at ;;
  }

  measure: count {
    type: count
  }

  measure: total_revenue {
    description: "Revenue in dollars"
    type: sum
    sql: ${amount} ;;
    tags: ["datahub_metric"]
  }

  measure: completed_orders {
    type: count_distinct
    sql: ${id} ;;
    filters: [status: "complete"]
    tags: ["datahub_metric"]
  }

  measure: average_order_value {
    type: number
    sql: ${total_revenue} / NULLIF(${count}, 0) ;;
    tags: ["datahub_metric"]
  }
}
