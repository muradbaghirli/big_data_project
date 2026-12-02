-- One row per calendar day that has at least one order (generated from the order dates).
select
    o_orderdate as date_key,
    cast(extract(year from o_orderdate) as int) as year,
    cast(extract(quarter from o_orderdate) as int) as quarter,
    cast(extract(month from o_orderdate) as int) as month,
    cast(extract(day from o_orderdate) as int) as day_of_month,
    cast(extract(year from o_orderdate) as int) * 100
        + cast(extract(month from o_orderdate) as int) as year_month
from (select distinct o_orderdate from raw.orders) d
