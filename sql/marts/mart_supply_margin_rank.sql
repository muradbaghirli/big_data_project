-- Join order: smaller input first. DataFusion's Iceberg provider reports no statistics, so
-- DataFusion builds the hash table on the left input as written (Spark's optimizer ignores
-- the written order).
-- Which parts earn the highest margin in each region? Top 100 per region.
with margins as (
    select
        f.part_key,
        s.region_name,
        sum(f.net_revenue) as revenue,
        sum(f.net_revenue - f.quantity * ps.supply_cost) as margin
    from models.dim_supplier s
    join models.fact_partsupp ps on ps.supplier_key = s.supplier_key
    join models.fact_lineitem f
        on f.part_key = ps.part_key
        and f.supplier_key = ps.supplier_key
    group by f.part_key, s.region_name
),
ranked as (
    select
        part_key,
        region_name,
        revenue,
        margin,
        rank() over (partition by region_name order by margin desc, part_key) as margin_rank
    from margins
)
select * from ranked where margin_rank <= 100
