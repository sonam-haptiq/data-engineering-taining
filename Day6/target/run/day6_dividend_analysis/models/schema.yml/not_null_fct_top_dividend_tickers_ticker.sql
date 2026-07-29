select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select ticker
from "postgres"."public"."fct_top_dividend_tickers"
where ticker is null



      
    ) dbt_internal_test