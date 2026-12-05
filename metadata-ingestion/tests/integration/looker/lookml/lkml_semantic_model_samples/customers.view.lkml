view: customers {
  sql_table_name: analytics.customers ;;

  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
  }

  dimension: name {
    type: string
  }

  dimension: region_id {
    hidden: yes
    type: number
  }

  measure: count {
    type: count
  }
}
