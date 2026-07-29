-- Build actual result given inputs
with dbt_internal_unit_test_actual as (
  select
    ticker,trade_date, 'actual' as "actual_or_expected"
  from (
    

with  __dbt__cte__stg_dividend_history as (

-- Fixture for stg_dividend_history
select 
    
    cast('AAPL' as text)
 as ticker, 
    
    cast('2024-01-02' as date)
 as trade_date, 
    
    cast(180.0 as numeric)
 as close_price, 
    
    cast(181.2 as numeric)
 as prev_close_price, 
    
    cast(181.0 as numeric)
 as open_price, 
    
    cast(True as boolean)
 as ex_dividend, 
    
    cast(0.24 as numeric)
 as dividend_amount
union all
select 
    
    cast('AAPL' as text)
 as ticker, 
    
    cast('2023-01-03' as date)
 as trade_date, 
    
    cast(175.0 as numeric)
 as close_price, 
    
    cast(176.2 as numeric)
 as prev_close_price, 
    
    cast(176.1 as numeric)
 as open_price, 
    
    cast(True as boolean)
 as ex_dividend, 
    
    cast(0.22 as numeric)
 as dividend_amount
union all
select 
    
    cast('MSFT' as text)
 as ticker, 
    
    cast('2024-02-01' as date)
 as trade_date, 
    
    cast(410.0 as numeric)
 as close_price, 
    
    cast(411.1 as numeric)
 as prev_close_price, 
    
    cast(411.0 as numeric)
 as open_price, 
    
    cast(True as boolean)
 as ex_dividend, 
    
    cast(0.75 as numeric)
 as dividend_amount
union all
select 
    
    cast('MSFT' as text)
 as ticker, 
    
    cast('2023-02-02' as date)
 as trade_date, 
    
    cast(405.0 as numeric)
 as close_price, 
    
    cast(406.1 as numeric)
 as prev_close_price, 
    
    cast(406.0 as numeric)
 as open_price, 
    
    cast(True as boolean)
 as ex_dividend, 
    
    cast(0.68 as numeric)
 as dividend_amount
union all
select 
    
    cast('TSLA' as text)
 as ticker, 
    
    cast('2024-03-01' as date)
 as trade_date, 
    
    cast(190.0 as numeric)
 as close_price, 
    
    cast(195.0 as numeric)
 as prev_close_price, 
    
    cast(193.0 as numeric)
 as open_price, 
    
    cast(True as boolean)
 as ex_dividend, 
    
    cast(0.1 as numeric)
 as dividend_amount
union all
select 
    
    cast('TSLA' as text)
 as ticker, 
    
    cast('2023-03-02' as date)
 as trade_date, 
    
    cast(185.0 as numeric)
 as close_price, 
    
    cast(190.0 as numeric)
 as prev_close_price, 
    
    cast(187.0 as numeric)
 as open_price, 
    
    cast(True as boolean)
 as ex_dividend, 
    
    cast(0.12 as numeric)
 as dividend_amount
), dividend_events as (
    select
        ticker,
        trade_date,
        close_price,
        prev_close_price,
        open_price,
        ex_dividend,
        dividend_amount,
        case
            when ex_dividend then prev_close_price - open_price
            else null
        end as price_drop,
        case
            when ex_dividend then (prev_close_price - open_price) - dividend_amount
            else null
        end as price_drop_vs_dividend,
        concat(ticker, '-', to_char(trade_date, 'YYYYMMDD')) as event_id
    from __dbt__cte__stg_dividend_history
    where ex_dividend = true
      and trade_date >= current_date - interval '5 years'
),

ticker_consistency as (
    select
        ticker,
        count(*) as total_dividend_events,
        sum(case when price_drop < dividend_amount then 1 else 0 end) as dividend_drop_matches,
        round(
            100.0 * avg(case when price_drop < dividend_amount then 1.0 else 0.0 end),
            2
        ) as consistency_percentage
    from dividend_events
    group by ticker
),

top_tickers as (
    select
        ticker
    from ticker_consistency
    order by consistency_percentage desc, total_dividend_events desc, ticker
    limit 2
)

select
    d.event_id,
    d.ticker,
    d.trade_date,
    d.close_price,
    d.prev_close_price,
    d.open_price,
    d.ex_dividend,
    d.dividend_amount,
    d.price_drop,
    d.price_drop_vs_dividend,
    c.consistency_percentage,
    c.total_dividend_events,
    c.dividend_drop_matches
from dividend_events as d
join ticker_consistency as c
    on d.ticker = c.ticker
join top_tickers as t
    on d.ticker = t.ticker
order by d.ticker, d.trade_date
  ) _dbt_internal_unit_test_actual
),
-- Build expected result
dbt_internal_unit_test_expected as (
  select
    ticker, trade_date, 'expected' as "actual_or_expected"
  from (
    select 
    
    cast('AAPL' as text)
 as ticker, 
    
    cast('2023-01-03' as date)
 as trade_date
union all
select 
    
    cast('AAPL' as text)
 as ticker, 
    
    cast('2024-01-02' as date)
 as trade_date
union all
select 
    
    cast('MSFT' as text)
 as ticker, 
    
    cast('2023-02-02' as date)
 as trade_date
union all
select 
    
    cast('MSFT' as text)
 as ticker, 
    
    cast('2024-02-01' as date)
 as trade_date
  ) _dbt_internal_unit_test_expected
)
-- Union actual and expected results
select * from dbt_internal_unit_test_actual
union all
select * from dbt_internal_unit_test_expected