with totals as (
  select (select count(*) from {{ ref('silver_quotes') }}) as total,
         (select sum(samples) from {{ ref('gold_daily') }}) as daily
)
select * from totals where total=0 or daily is null or total <> daily
