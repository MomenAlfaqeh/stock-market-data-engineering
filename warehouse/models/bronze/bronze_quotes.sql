select event_id, upper(trim(symbol)) as symbol, price,
       cast(quote_time_utc as {{ 'timestamp_tz' if target.type == 'snowflake' else 'timestamptz' }}) as quoted_at,
       partition_id, record_offset
from {{ source('landing', 'stock_quotes') }}
