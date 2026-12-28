select * from {{ ref('gold_daily') }}
where samples < 1 or first_price not between low_price and high_price
   or last_price not between low_price and high_price
