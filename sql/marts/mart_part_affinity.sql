-- Which parts are bought together?
-- The self-join on order_key materializes every within-order part pair (~120M at SF10), and
-- the GROUP BY has nearly as many groups. We keep only pairs bought together more than once:
-- the engine still has to do the full join + aggregation, but the written output stays small.
select
    a.part_key as part_a,
    b.part_key as part_b,
    count(*) as times_bought_together
from models.fact_lineitem a
join models.fact_lineitem b
    on a.order_key = b.order_key
    and a.part_key < b.part_key
group by a.part_key, b.part_key
having count(*) > 1
