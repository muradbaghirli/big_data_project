-- TPC-H Q20: potential part promotion
select s_name, s_address
from raw.supplier, raw.nation
where s_suppkey in (
        select ps_suppkey
        from raw.partsupp
        where ps_partkey in (select p_partkey from raw.part where p_name like 'forest%')
            and ps_availqty > (
                select 0.5 * sum(l_quantity)
                from raw.lineitem
                where l_partkey = ps_partkey
                    and l_suppkey = ps_suppkey
                    and l_shipdate >= date '1994-01-01'
                    and l_shipdate < date '1995-01-01'
            )
    )
    and s_nationkey = n_nationkey
    and n_name = 'CANADA'
order by s_name;
