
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