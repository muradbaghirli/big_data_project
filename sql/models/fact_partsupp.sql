-- One row per (part, supplier).
select
    ps_partkey as part_key,
    ps_suppkey as supplier_key,
    ps_availqty as available_qty,
    ps_supplycost as supply_cost,
    ps_supplycost * ps_availqty as inventory_value
from raw.partsupp
