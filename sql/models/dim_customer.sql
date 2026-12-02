-- One row per customer, denormalized with nation and region.
select
    c.c_custkey as customer_key,
    c.c_name as name,
    c.c_address as address,
    c.c_phone as phone,
    c.c_acctbal as account_balance,
    c.c_mktsegment as market_segment,
    n.n_name as nation_name,
    r.r_name as region_name
from raw.customer c
join raw.nation n on c.c_nationkey = n.n_nationkey
join raw.region r on n.n_regionkey = r.r_regionkey
