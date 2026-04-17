select
  c.customer_name,
  count(o.order_id) as num_orders,
  round(sum(case when o.status != 'canceled' then o.total_amount else 0 end), 2) as total_spent
from orders_current o
join customers_current c
  on o.customer_id = c.customer_id
group by c.customer_name
order by total_spent desc
limit 10
