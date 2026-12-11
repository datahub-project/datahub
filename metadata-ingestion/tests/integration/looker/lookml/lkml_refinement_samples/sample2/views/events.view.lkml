view: events {
  sql_table_name: public.events ;;

  dimension: id {
    type: number
    primary_key: yes
    sql: ${TABLE}."id" ;;
  }
}
