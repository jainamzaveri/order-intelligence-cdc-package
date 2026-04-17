select
  status,
  count(*) as order_count,
  round(sum(total_amount), 2) as revenue
from orders_current
where status is not null
group by status
order by order_count desc
