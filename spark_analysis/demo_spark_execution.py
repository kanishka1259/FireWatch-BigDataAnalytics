"""
Demonstration Script: Proving Live Apache Spark Execution
NASA FIRMS Big Data Pipeline (~9.51 Million Records)
"""

import os
import sys
import time

if sys.platform.startswith('win'):
    sys.stdout.reconfigure(encoding='utf-8')
    sys.stderr.reconfigure(encoding='utf-8')

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, max as spark_max
from pyspark.storagelevel import StorageLevel

DATA_PATH = "fire_archive_SV-C2_817450.csv"

def demonstrate_spark():
    print("=" * 75)
    print("⚡ PROVING APACHE SPARK DISTRIBUTED EXECUTION")
    print("=" * 75)

    # 1. Initialize Spark with Console Progress & Web UI ENABLED
    print("\n[1/5] Starting SparkSession with live console progress bars...")
    spark = SparkSession.builder \
        .appName("FireWatch_Live_Demonstration") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.ui.showConsoleProgress", "true") \
        .getOrCreate()

    sc = spark.sparkContext
    sc.setLogLevel("INFO") # Set to INFO so Spark prints stage and task distribution logs

    # Display Spark Metadata
    print("\n" + "-" * 50)
    print("📌 SPARK RUNTIME METADATA (PROOF OF EXECUTION):")
    print(f"  • Spark Version       : {spark.version}")
    print(f"  • Master URL          : {sc.master}")
    print(f"  • Application ID      : {sc.applicationId}")
    print(f"  • Default Parallelism : {sc.defaultParallelism} Cores/Slots")
    print(f"  • Live Spark Web UI   : {sc.uiWebUrl}")
    print("-" * 50)

    # 2. Lazy Evaluation & Catalyst Execution Plan (explain)
    print("\n[2/5] Demonstrating Lazy Evaluation & Physical DAG Plan...")
    df_raw = spark.read.option("header", "true").option("inferSchema", "true").csv(DATA_PATH)
    
    query = df_raw.filter(col("frp") > 50.0) \
                  .groupBy("daynight") \
                  .agg(count("*").alias("count"), avg("frp").alias("avg_frp"))

    print("\nCatalyst Optimizer Physical Plan (explain):")
    query.explain(mode="formatted")

    # 3. Action Execution with Live Progress Bars
    print("\n[3/5] Triggering Distributed Action (Notice the live Spark Stage bars below):")
    t0 = time.time()
    results = query.collect()
    duration = time.time() - t0

    print(f"\n  Query executed across 9.51M rows in {duration:.2f} seconds!")
    print("  Aggregated Results:")
    for row in results:
        print(f"    -> Diurnal: {row['daynight']} | Extreme Fires: {row['count']:,} | Avg FRP: {row['avg_frp']:.2f} MW")

    # 4. In-Memory RDD Caching Benchmark (StorageLevel.MEMORY_ONLY)
    print("\n[4/5] Proving Spark In-Memory Caching (StorageLevel.MEMORY_ONLY)...")
    rdd = df_raw.select("latitude", "longitude", "frp").rdd.persist(StorageLevel.MEMORY_ONLY)

    # Pass 1: Uncached (reads from disk)
    t_uncached_start = time.time()
    count_1 = rdd.count()
    t_uncached = time.time() - t_uncached_start
    print(f"  • Uncached Pass 1 (Disk Scan)  : {count_1:,} rows in {t_uncached:.2f}s")

    # Pass 2: Cached (reads from RAM)
    t_cached_start = time.time()
    count_2 = rdd.count()
    t_cached = time.time() - t_cached_start
    print(f"  • Cached Pass 2 (RAM In-Memory): {count_2:,} rows in {t_cached:.2f}s")
    speedup = t_uncached / max(t_cached, 0.001)
    print(f"  🚀 In-Memory Caching Speedup: {speedup:.1f}x FASTER!")

    # 5. Keep Spark Alive for Web UI Inspection
    print("\n" + "=" * 75)
    print("🌐 SPARK WEB UI IS LIVE AT:")
    print(f"   👉 {sc.uiWebUrl} (or http://localhost:4040)")
    print("=" * 75)
    print("Inspect the Web UI to see:")
    print("  1. 'Jobs' Tab: Completed and Active stages")
    print("  2. 'Stages' Tab: Visual DAG (Directed Acyclic Graph) of operations")
    print("  3. 'Storage' Tab: In-Memory Cached RDD partitions in RAM")
    print("  4. 'Executors' Tab: Active thread pools, task counts, and memory usage")
    print("-" * 75)
    
    try:
        input("\n⌨️  Press [Enter] in this terminal when you are done inspecting the Spark Web UI...")
    except Exception:
        time.sleep(10)

    spark.stop()
    print("SparkSession stopped cleanly.")

if __name__ == "__main__":
    demonstrate_spark()
