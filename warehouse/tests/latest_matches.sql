with expected as (
  select symbol, max(quoted_at) as latest_at, count(*) as n
  from {{ ref('silver_quotes') }} group by symbol
)
select e.symbol from expected e full outer join {{ ref('gold_latest') }} l on l.symbol=e.symbol
where l.symbol is null or e.symbol is null or l.quoted_at <> e.latest_at
   or l.samples <> e.n or (e.n=1 and l.change_pct is not null)
