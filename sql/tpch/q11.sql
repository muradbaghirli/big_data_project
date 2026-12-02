-- TPC-H Q11: important stock identification (fraction = 0.0001 / SF)
select ps_partkey, sum(ps_supplycost * ps_availqty) as value
from raw.partsupp, raw.supplier, raw.nation
where ps_suppkey = s_suppkey
    and s_nationkey = n_nationkey
    and n_name = 'GERMANY'
group by ps_partkey
having sum(ps_supplycost * ps_availqty) > (
    select sum(ps_supplycost * ps_availqty) * {{Q11_FRACTION}}
    from raw.partsupp, raw.supplier, raw.nation
    where ps_suppkey = s_suppkey
        and s_nationkey = n_nationkey
        and n_name = 'GERMANY'
)
order by value desc;
