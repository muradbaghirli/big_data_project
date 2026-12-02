-- One row per order line, joined with its order header.
-- Join order: smaller input first. DataFusion's Iceberg provider reports no statistics, so
-- DataFusion builds the hash table on the left input as written (Spark's optimizer ignores
-- the written order).
select
    l.l_orderkey as order_key,
    l.l_linenumber as line_number,
    o.o_custkey as customer_key,
    l.l_partkey as part_key,
    l.l_suppkey as supplier_key,
    o.o_orderdate as order_date,
    l.l_shipdate as ship_date,
    l.l_commitdate as commit_date,
    l.l_receiptdate as receipt_date,
    l.l_quantity as quantity,
    l.l_extendedprice as extended_price,
    l.l_discount as discount,
    l.l_tax as tax,
    l.l_extendedprice * (1 - l.l_discount) as net_revenue,
    l.l_returnflag as return_flag,
    l.l_linestatus as line_status,
    l.l_shipmode as ship_mode,
    o.o_orderpriority as order_priority
from raw.orders o
join raw.lineitem l on l.l_orderkey = o.o_orderkey
