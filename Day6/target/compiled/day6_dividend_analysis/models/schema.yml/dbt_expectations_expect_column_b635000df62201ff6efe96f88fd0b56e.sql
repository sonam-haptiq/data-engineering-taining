


    with grouped_expression as (
    select
        
        
    
  
count(distinct ticker) = 2
 as expression


    from "postgres"."public"."fct_top_dividend_tickers"
    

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


