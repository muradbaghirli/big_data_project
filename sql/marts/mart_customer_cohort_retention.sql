-- For each first-order month (cohort), how many customers order again N months later?
with orders_m as (
    select
        customer_key,
        cast(extract(year from order_date) as int) * 12
            + cast(extract(month from order_date) as int) as month_idx
    from models.fact_orders
),
cohorted as (
    select
        customer_key,
        month_idx,
        min(month_idx) over (partition by customer_key) as cohort_idx
    from orders_m
),
activity as (
    select
        cohort_idx,
        month_idx - cohort_idx as months_since_first,
        count(distinct customer_key) as active_customers
    from cohorted
    group by cohort_idx, month_idx - cohort_idx
)
select
    a.cohort_idx,
    a.months_since_first,
    a.active_customers,
    s.active_customers as cohort_size,
    cast(a.active_customers as double) / s.active_customers as retention_rate
from activity a
join activity s
    on a.cohort_idx = s.cohort_idx
    and s.months_since_first = 0
