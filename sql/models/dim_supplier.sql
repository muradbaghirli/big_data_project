-- One row per supplier, denormalized with nation and region.
select
    s.s_suppkey as supplier_key,
    s.s_name as name,
    s.s_address as address,
    s.s_phone as phone,
    s.s_acctbal as account_balance,
    n.n_name as nation_name,
    r.r_name as region_name
from raw.supplier s
join raw.nation n on s.s_nationkey = n.n_nationkey
join raw.region r on n.n_regionkey = r.r_regionkey
