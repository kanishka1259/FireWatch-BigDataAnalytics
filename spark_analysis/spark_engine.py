"""
PySpark Live Engine Service for Flask Web Dashboard & Real-Time Analytics
Singleton SparkSession manager with live querying, Catalyst DAG inspection, and benchmarking.
"""

import os
import sys
import time
import threading

if sys.platform.startswith('win'):
    sys.stdout.reconfigure(encoding='utf-8')
    sys.stderr.reconfigure(encoding='utf-8')

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, DoubleType, StringType, IntegerType
)
from pyspark.sql.functions import (
    col, count, avg, max as spark_max, min as spark_min, round as spark_round, when
)
from pyspark.storagelevel import StorageLevel

DATA_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "fire_archive_SV-C2_817450.csv"))
SAMPLE_DATA_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "outputs", "data", "spark_sample.parquet"))

SCHEMA = StructType([
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("brightness", DoubleType(), True),
    StructField("scan", DoubleType(), True),
    StructField("track", DoubleType(), True),
    StructField("acq_date", StringType(), True),
    StructField("acq_time", IntegerType(), True),
    StructField("satellite", StringType(), True),
    StructField("instrument", StringType(), True),
    StructField("confidence", StringType(), True),
    StructField("version", StringType(), True),
    StructField("bright_t31", DoubleType(), True),
    StructField("frp", DoubleType(), True),
    StructField("daynight", StringType(), True),
    StructField("type", IntegerType(), True),
])

class SparkEngine:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = super(SparkEngine, cls).__new__(cls)
                cls._instance._initialized = False
            return cls._instance

    def __init__(self):
        if self._initialized:
            return
        self.spark = None
        self.df = None
        self.status = "OFFLINE"
        self.init_error = None
        self.init_thread = None
        self.total_records = 9511402
        self.app_id = None
        self.ui_url = "http://localhost:4040"
        self.is_cached = False
        self._initialized = True

    def start_async(self):
        """Starts SparkSession in a background thread so web server stays responsive."""
        if self.status in ["INITIALIZING", "ONLINE"]:
            return
        self.status = "INITIALIZING"
        self.init_thread = threading.Thread(target=self._init_spark, daemon=True)
        self.init_thread.start()

    def _init_spark(self):
        try:
            print("⚡ [PySpark Engine] Initializing SparkSession...")
            t0 = time.time()
            self.spark = SparkSession.builder \
                .appName("FireWatch_Flask_PySpark_Engine") \
                .master("local[*]") \
                .config("spark.driver.memory", "3g") \
                .config("spark.sql.shuffle.partitions", "4") \
                .config("spark.executor.heartbeatInterval", "60s") \
                .config("spark.network.timeout", "300s") \
                .config("spark.rpc.askTimeout", "60s") \
                .config("spark.ui.enabled", "true") \
                .config("spark.ui.port", "4040") \
                .getOrCreate()

            sc = self.spark.sparkContext
            sc.setLogLevel("WARN")
            self.app_id = sc.applicationId
            self.ui_url = sc.uiWebUrl or "http://localhost:4040"

            # Check for dataset
            if os.path.exists(DATA_PATH):
                print(f"⚡ [PySpark Engine] Registering DataFrame from {DATA_PATH}...")
                raw_df = self.spark.read.schema(SCHEMA).option("header", "true").csv(DATA_PATH)
                
                # Add engineered columns lazily via Catalyst optimizer
                self.df = raw_df.withColumn("brightness_diff", spark_round(col("brightness") - col("bright_t31"), 2)) \
                                .withColumn("hour", (col("acq_time") / 100).cast(IntegerType())) \
                                .withColumn("is_day", col("daynight") == "D") \
                                .withColumn("severity_tier", 
                                    when(col("frp") >= 50.0, "Extreme")
                                    .when(col("frp") >= 20.0, "High")
                                    .when(col("frp") >= 5.0, "Moderate")
                                    .otherwise("Low")
                                )
                self.df.createOrReplaceTempView("fire_records")
                self.df.createOrReplaceTempView("fire_records_enriched")
            else:
                print("⚡ [PySpark Engine] Warning: CSV not found, creating dummy view.")
                self.df = self.spark.createDataFrame([], SCHEMA)
                self.df.createOrReplaceTempView("fire_records")

            self.status = "ONLINE"
            elapsed = time.time() - t0
            print(f"✅ [PySpark Engine] SparkSession Ready in {elapsed:.2f}s! UI available at {self.ui_url}")
        except Exception as e:
            self.status = "ERROR"
            self.init_error = str(e)
            print(f"❌ [PySpark Engine] Initialization error: {e}")

    def get_status(self):
        if self.status == "ONLINE" and self.spark:
            sc = self.spark.sparkContext
            return {
                "status": "ONLINE",
                "spark_version": self.spark.version,
                "master": sc.master,
                "app_name": sc.appName,
                "app_id": sc.applicationId,
                "default_parallelism": sc.defaultParallelism,
                "ui_url": sc.uiWebUrl or "http://localhost:4040",
                "total_records": self.total_records,
                "is_cached": self.is_cached
            }
        elif self.status == "INITIALIZING":
            return {
                "status": "INITIALIZING",
                "message": "SparkSession is starting in the background...",
                "ui_url": "http://localhost:4040"
            }
        elif self.status == "ERROR":
            return {
                "status": "ERROR",
                "error": self.init_error
            }
        else:
            return {
                "status": "OFFLINE",
                "message": "PySpark engine is offline. Call /api/spark/start to launch."
            }

    def execute_sql(self, sql_query, limit=50):
        if self.status != "ONLINE" or not self.spark:
            return {
                "success": False,
                "error": f"PySpark engine is not online (current status: {self.status}). Please start it first."
            }

        # Basic security sanity check: only allow SELECT or WITH queries
        trimmed = sql_query.strip().lower()
        if not (trimmed.startswith("select") or trimmed.startswith("with")):
            return {
                "success": False,
                "error": "Only SELECT or WITH queries are permitted on the PySpark temporary view."
            }

        try:
            t0 = time.time()
            df_result = self.spark.sql(sql_query)
            
            # Extract Catalyst Execution Plan
            catalyst_plan = ""
            try:
                # Capture explain string
                catalyst_plan = df_result._sc._jvm.PythonUtils.explainString(
                    df_result._jdf.queryExecution(), "formatted"
                )
            except Exception:
                try:
                    catalyst_plan = df_result._jdf.queryExecution().simpleString()
                except Exception:
                    catalyst_plan = "Catalyst Physical Plan available in Spark Web UI."

            # Fetch top rows up to limit
            rows = df_result.limit(limit).collect()
            columns = df_result.columns
            data = [row.asDict() for row in rows]
            duration = time.time() - t0

            return {
                "success": True,
                "columns": columns,
                "data": data,
                "row_count": len(data),
                "duration_seconds": round(duration, 3),
                "catalyst_plan": catalyst_plan
            }
        except Exception as e:
            return {
                "success": False,
                "error": str(e)
            }

    def run_preset_query(self, preset_id):
        presets = {
            "diurnal_analysis": {
                "title": "Diurnal Energetics (Day vs. Night)",
                "sql": "SELECT daynight, count(*) as fire_count, round(avg(frp), 2) as avg_frp, round(max(frp), 2) as max_frp, round(avg(brightness), 2) as avg_brightness FROM fire_records GROUP BY daynight ORDER BY fire_count DESC"
            },
            "extreme_fires": {
                "title": "Extreme Wildfires (FRP >= 50 MW)",
                "sql": "SELECT confidence, daynight, count(*) as extreme_count, round(avg(frp), 2) as avg_frp, round(max(frp), 2) as peak_frp FROM fire_records WHERE frp >= 50.0 GROUP BY confidence, daynight ORDER BY extreme_count DESC"
            },
            "confidence_distribution": {
                "title": "Confidence Rating Breakdown",
                "sql": "SELECT confidence, count(*) as detections, round(avg(frp), 2) as mean_frp, round(avg(brightness), 2) as mean_brightness FROM fire_records GROUP BY confidence ORDER BY detections DESC"
            },
            "top_hotspots": {
                "title": "Top 10 Highest Energy Hotspots",
                "sql": "SELECT latitude, longitude, frp, brightness, bright_t31, round(brightness - bright_t31, 2) as brightness_diff, confidence, daynight, acq_date FROM fire_records ORDER BY frp DESC LIMIT 10"
            }
        }

        if preset_id not in presets:
            return {"success": False, "error": f"Unknown preset: {preset_id}"}

        preset = presets[preset_id]
        res = self.execute_sql(preset["sql"])
        res["preset_title"] = preset["title"]
        res["sql_query"] = preset["sql"]
        return res

    def run_benchmark(self):
        if self.status != "ONLINE" or not self.spark:
            return {"success": False, "error": "Spark engine is not online."}

        try:
            # Benchmark on a filtered subset of 9.5M rows
            df_target = self.df.select("latitude", "longitude", "frp").filter(col("frp") > 25.0)

            # Pass 1: Uncached Scan
            t0 = time.time()
            count_uncached = df_target.count()
            t_uncached = max(time.time() - t0, 0.001)

            # Persist in Memory
            df_cached = df_target.persist(StorageLevel.MEMORY_ONLY)
            # Materialize cache
            df_cached.count()
            self.is_cached = True

            # Pass 2: In-Memory RAM Cached Scan
            t1 = time.time()
            count_cached = df_cached.count()
            t_cached = max(time.time() - t1, 0.001)

            speedup = t_uncached / t_cached

            return {
                "success": True,
                "record_count": count_uncached,
                "uncached_seconds": round(t_uncached, 3),
                "cached_seconds": round(t_cached, 3),
                "speedup_factor": round(speedup, 1),
                "storage_level": "StorageLevel.MEMORY_ONLY",
                "summary": f"In-Memory Spark caching executed {speedup:.1f}x faster ({t_cached:.3f}s vs {t_uncached:.3f}s) across {count_uncached:,} extreme fire records."
            }
        except Exception as e:
            return {"success": False, "error": str(e)}

spark_engine = SparkEngine()
