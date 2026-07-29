select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

select
    event_id as unique_field,
    count(*) as n_records

from "postgres"."public"."fct_top_dividend_tickers"
where event_id is not null
group by event_id
having count(*) > 1



      
    ) dbt_internal_test