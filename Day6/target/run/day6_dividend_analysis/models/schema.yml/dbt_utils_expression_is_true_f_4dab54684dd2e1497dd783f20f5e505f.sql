select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      



select
    1
from (select * from "postgres"."public"."fct_top_dividend_tickers" where 1 = 1) dbt_subquery

where not(trade_date trade_date >= DATE '2021-07-29' AND trade_date <= DATE '2026-07-29')


      
    ) dbt_internal_test