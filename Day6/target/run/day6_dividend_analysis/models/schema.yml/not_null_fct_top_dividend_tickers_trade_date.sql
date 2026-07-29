select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select trade_date
from "postgres"."public"."fct_top_dividend_tickers"
where trade_date is null



      
    ) dbt_internal_test