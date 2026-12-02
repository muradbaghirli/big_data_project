-- Recency / frequency / monetary scores (quintiles) for every customer.
-- Join order: smaller input first. DataFusion's Iceberg provider reports no statistics, so
-- DataFusion builds the hash table on the left input as written (Spark's optimizer ignores
-- the written order).
-- customer_key is a tie-breaker so NTILE assignments are deterministic across engines.
with per_customer as (
    select
        f.customer_key,
        c.market_segment,
        c.nation_name,
        max(f.order_date) as last_order_date,
        count(distinct f.order_key) as frequency,
        sum(f.net_revenue) as monetary
    from models.dim_customer c
    join models.fact_lineitem f on f.customer_key = c.customer_key
    group by f.customer_key, c.market_segment, c.nation_name
)
select
    customer_key,
    market_segment,
    nation_name,
    last_order_date,
    frequency,
    monetary,
    ntile(5) over (order by last_order_date, customer_key) as r_score,
    ntile(5) over (order by frequency, customer_key) as f_score,
    ntile(5) over (order by monetary, customer_key) as m_score
from per_customer
