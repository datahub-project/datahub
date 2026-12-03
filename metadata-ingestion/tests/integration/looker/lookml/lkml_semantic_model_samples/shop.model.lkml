connection: "my_connection"

include: "*.view.lkml"

explore: orders {
  label: "Orders"
  description: "Orders with their customers and line items"

  join: customers {
    type: left_outer
    relationship: many_to_one
    sql_on: ${orders.customer_id} = ${customers.id} ;;
  }

  join: buyer {
    from: customers
    foreign_key: buyer_id
  }

  join: order_items {
    relationship: one_to_many
    sql_on: ${orders.id} = ${order_items.order_id} AND ${orders.store_id} = ${order_items.store_id} ;;
  }

  join: promotions {
    sql_on: ${orders.promo_code} = ${promotions.code} AND ${promotions.active} ;;
  }
}

explore: orders_with_regions {
  extends: [orders]
  view_name: orders
  label: "Orders by region"

  join: regions {
    relationship: many_to_one
    sql_on: ${customers.region_id} = ${regions.id} ;;
  }
}
