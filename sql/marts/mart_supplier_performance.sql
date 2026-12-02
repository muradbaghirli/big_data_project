-- Join order: smaller input first. DataFusion's Iceberg provider reports no statistics, so
-- DataFusion builds the hash table on the left input as written (Spark's optimizer ignores
-- the written order).
-- How reliable is each supplier? Exact median and p95 delivery delay (receipt - commit, days).
select
    s.supplier_key,
    s.name,
    s.nation_name,
    s.region_name,
    count(*) as line_count,
    avg(case when f.delay_days > 0 then 1.0 else 0.0 end) as late_rate,
    percentile_cont(0.5) within group (order by f.delay_days) as median_delay_days,
    percentile_cont(0.95) within group (order by f.delay_days) as p95_delay_days
from models.dim_supplier s
join (
    select supplier_key, {{days_between(commit_date, receipt_date)}} as delay_days
    from models.fact_lineitem
) f on f.supplier_key = s.supplier_key
group by s.supplier_key, s.name, s.nation_name, s.region_name
