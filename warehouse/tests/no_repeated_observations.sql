select symbol, quoted_at from {{ ref('silver_quotes') }}
group by symbol, quoted_at having count(*) > 1
