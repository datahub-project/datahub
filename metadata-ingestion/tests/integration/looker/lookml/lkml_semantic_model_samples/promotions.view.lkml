view: promotions {
  sql_table_name: analytics.promotions ;;

  dimension: code {
    primary_key: yes
    type: string
  }

  dimension: active {
    type: yesno
  }
}
