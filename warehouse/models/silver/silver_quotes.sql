-- One observation per symbol and source instant. A later offset supersedes a repeat.
select event_id, symbol, price, quoted_at, partition_id, record_offset
from {{ ref('bronze_quotes') }}
where price > 0 and symbol <> '' and quoted_at is not null
qualify row_number() over (
  partition by symbol, quoted_at order by record_offset desc, partition_id desc
) = 1
