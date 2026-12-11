view: customer_orders_ndt {
  derived_table: {
    explore_source: orders {
      column: id {}
      column: amount {}
    }
  }

  dimension: id {
    type: number
  }

  dimension: amount {
    type: number
  }
}
