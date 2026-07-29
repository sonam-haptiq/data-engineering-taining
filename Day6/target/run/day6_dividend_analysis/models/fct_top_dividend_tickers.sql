
  
    

  create  table "postgres"."public"."fct_top_dividend_tickers__dbt_tmp"
  
  
    as
  
  (
    

with  __dbt__cte__stg_dividend_history as (


select
    ticker,
    trade_date,
    close_price,
    prev_close_price,
    open_price,
    ex_dividend,
    dividend_amount
from "postgres"."public"."stg_dividend_history"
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
  );
  