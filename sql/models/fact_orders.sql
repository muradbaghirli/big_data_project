-- One row per order.
select
    o_orderkey as order_key,
    o_custkey as customer_key,
    o_orderdate as order_date,
    o_orderstatus as order_status,
    o_orderpriority as order_priority,
    o_shippriority as ship_priority,
    o_totalprice as total_price
from raw.orders
