-- Reads and sorts the whole fact table to keep one row per symbol.
select distinct on (symbol) symbol, trading_date, close
from warehouse.fct_daily_price
order by symbol, trading_date desc
