-- Observed snapshots, not official exchange candles. The day boundary is UTC.
with dated as (
  select symbol, price, quoted_at,
         cast({% if target.type == 'snowflake' %}convert_timezone('UTC', quoted_at){% else %}timezone('UTC', quoted_at){% endif %} as date) as quote_day
  from {{ ref('silver_quotes') }}
), ordered as (
  select *,
         row_number() over (partition by symbol, quote_day order by quoted_at) as first_n,
         row_number() over (partition by symbol, quote_day order by quoted_at desc) as last_n
  from dated
)
select symbol, quote_day, count(*) as samples,
       max(case when first_n = 1 then price end) as first_price,
       max(price) as high_price, min(price) as low_price,
       max(case when last_n = 1 then price end) as last_price
from ordered
group by symbol, quote_day
