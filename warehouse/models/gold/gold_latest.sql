with observations as (
  select symbol, quoted_at, price,
         lag(price) over (partition by symbol order by quoted_at) as previous_price,
         count(*) over (partition by symbol) as samples
  from {{ ref('silver_quotes') }}
)
select symbol, quoted_at, price, previous_price,
       round(100.0 * (price - previous_price) / nullif(previous_price,0), 4) as change_pct,
       samples
from observations
qualify row_number() over (partition by symbol order by quoted_at desc) = 1
