"""DataFusion: Iceberg TableProvider vs plain Parquet scan of the same Iceberg data files."""
import statistics, time
from urllib.parse import urlparse
from datafusion import SessionConfig, SessionContext
from dfbench.config import Settings, TPCH_TABLES
from dfbench.engines.datafusion_engine import DataFusionEngine
from dfbench.sql import load_sql
import os, tempfile

s = Settings(scale_factor=10)
ice = DataFusionEngine(s)
pq = SessionContext(SessionConfig().with_target_partitions(s.threads))
pq.sql("CREATE SCHEMA raw").collect()
tmp = tempfile.mkdtemp()
for t in TPCH_TABLES:
    tbl = ice.catalog.load_table(f"raw.{t}")
    d = os.path.join(tmp, t); os.makedirs(d)
    for i, task in enumerate(tbl.scan().plan_files()):
        os.symlink(urlparse(task.file.file_path).path, os.path.join(d, f"{i:04d}.parquet"))
    pq.register_parquet(f"raw.{t}", d)

def bench(ctx, sql):
    ctx.sql(sql).collect()  # warm-up
    ts = []
    for _ in range(3):
        t = time.perf_counter(); ctx.sql(sql).collect(); ts.append(time.perf_counter() - t)
    return statistics.median(ts)

print("query iceberg_s parquet_s speedup")
from dfbench.sql import tpch_query_names
for q in tpch_query_names():
    sql = load_sql(s.sql_dir / "tpch", q, "datafusion", 10)
    a, b = bench(ice.ctx, sql), bench(pq, sql)
    print(f"{q} {a:.2f} {b:.2f} {a/b:.1f}x")
