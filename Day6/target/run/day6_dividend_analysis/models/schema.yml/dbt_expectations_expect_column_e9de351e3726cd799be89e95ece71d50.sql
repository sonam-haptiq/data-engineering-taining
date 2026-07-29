select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      






    with grouped_expression as (
    select
        
        
    
  
( 1=1 and trade_date >= 2021-07-30 and trade_date <= 2026-07-29
)
 as expression


    from (select * from "postgres"."public"."fct_top_dividend_tickers" where trade_date is not null) dbt_subquery
    

),
validation_errors as (

    select
        *
    from
        grouped_expression
    where
        not(expression = true)

)

select *
from validation_errors








      
    ) dbt_internal_test