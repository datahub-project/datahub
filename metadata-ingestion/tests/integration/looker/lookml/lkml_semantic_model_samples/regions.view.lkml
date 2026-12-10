view: regions {
  sql_table_name: analytics.regions ;;

  dimension: id {
    primary_key: yes
    type: number
  }

  dimension: name {
    type: string
  }
}
