select * from {{ ref('bronze_quotes') }}
where price <= 0 or price is null or trim(symbol) = ''
