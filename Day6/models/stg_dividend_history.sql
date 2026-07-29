{{ config(materialized='ephemeral') }}

select
    ticker,
    trade_date,
    close_price,
    prev_close_price,
    open_price,
    ex_dividend,
    dividend_amount
from {{ source('stocks', 'stg_dividend_history') }}
