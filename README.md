# 🔥 FireWatch: NASA FIRMS Big Data Analytics & Wildfire Dispatch AI

An end-to-end Big Data & Machine Learning case study processing **9.51 Million satellite telemetry records (~731 MB)** from the **NASA FIRMS** global fire archive. Featuring distributed **PySpark** preprocessing and EDA, an operational **Wildfire Alert & Rapid Dispatch (WARD)** decision framework, predictive **Random Forest & Gradient Boosted Trees** models, **MongoDB NoSQL** integration, and a full-stack **Flask + Leaflet.js** interactive dashboard.

---

## 🌟 Key Features

- **Distributed Big Data Engine**: Ingests and cleans 9,511,402 records in ~120s using PySpark.
- **5 Frame Analytical Questions**: Resolves core spatiotemporal, diurnal vs. nocturnal, land cover source, thermal contrast, and extreme hotspot clustering dynamics.
- **WARD Decision Framework**: Real-time operational decision framework mapping physical fire parameters to actionable emergency dispatch protocols.
- **Dual ML Architecture**:
  - **Fire Severity Classifier**: Random Forest (74.7% 4-class accuracy, 0.874 ROC-AUC) & GBT.
  - **FRP Regressor**: Predicts continuous Fire Radiative Power (MW) for water/retardant drop volume estimation.
- **NoSQL Persistence**: MongoDB integration with embedded document store fallback, featuring geospatial indexing and bounding-box queries.
- **Interactive Full-Stack Web App**: Dark-mode glassmorphic dashboard with live Leaflet.js clustering, Chart.js analytics, and real-time inference simulator.

---

## 🏗️ Architecture & Pipeline

```text
[NASA FIRMS Raw VIIRS / MODIS Archive] (9.51M Records, ~731 MB)
                         │
                         ▼
             [PySpark Distributed Engine]
       ├── Data Cleansing & Schema Casting
       ├── Thermal Contrast ΔT = (Brightness - Bright_T31)
       └── Resolution of 5 Core Analytical Questions
                         │
         ┌───────────────┴───────────────┐
         ▼                               ▼
  [Aggregated Data & JSON]       [ML Training Pipeline]
         │                       ├── Random Forest Classifier
         │                       ├── HistGradientBoosting
         │                       └── FRP Continuous Regressor
         ▼                               │
  [NoSQL MongoDB Store]                  │
  (Geospatial & Severity Index)          ▼
         │                        [Saved Models]
         └───────────────┬───────────────┘
                         ▼
        [Full-Stack Flask Web Application]
       ├── REST APIs (/api/stats, /api/predict, /api/hotspots)
       ├── Interactive Leaflet.js Clustered Map
       └── Real-Time WARD Operational Dispatch Simulator
```

---

## 📊 Analytical Findings (5 Frame Questions)

1. **Spatiotemporal Wildfire Dynamics**: Peak global wildfire activity is concentrated between **July and October** (1.25M to 1.45M fires/month).
2. **Diurnal vs. Nocturnal Thermal Energetics**: Daytime detections represent 70.3% of events, but nocturnal detections with $\text{FRP} \ge 30\text{ MW}$ signify aggressive crown fires requiring highest-priority dispatch.
3. **Land Cover Source Screening**: 90.1% of detections are genuine vegetation fires, while 8.9% are static industrial gas flares requiring spatial polygon masking.
4. **Thermal Radiative Correlation**: VIIRS Channel I-4 brightness and $\Delta T$ exhibit strong correlation ($r = +0.658$) with physical FRP.
5. **Extreme Hotspot Clustering**: Establishes the 4-tier WARD operational dispatch framework (Tier 0: $\ge 50\text{ MW}$ immediate aerial drop down to Tier 3: $<5\text{ MW}$ surveillance).

---

## 🚀 Quickstart & Usage

### 1. Requirements
- Python 3.10+
- Apache Spark 3.5.8 and a compatible Java runtime (Java 11 or 17 recommended)
- MongoDB is optional; the application falls back to its embedded SQLite store

### 2. Ubuntu / WSL setup
Run these commands in the Ubuntu terminal from the repository root. When the
repository is on the Windows `D:` drive, its WSL path is `/mnt/d/bigdata_project`.
The `fire_archive_SV-C2_817450.csv` dataset is already in the repository root.

```bash
cd /mnt/d/bigdata_project
mkdir -p ~/.venvs
python3 -m venv ~/.venvs/firewatch
source ~/.venvs/firewatch/bin/activate
python -m pip install --upgrade pip
python -m pip install pyspark==3.5.8 pandas numpy matplotlib seaborn scikit-learn flask pymongo plotly joblib

# Confirm the runtime and source data before running the pipeline.
java -version
python -c "import pyspark; print(pyspark.__version__)"
spark-shell --version
test -f fire_archive_SV-C2_817450.csv && echo "Dataset found"
```

If creating the virtual environment reports that `venv` is unavailable, install
Ubuntu's `python3-venv` package, then repeat the setup. Activate
`~/.venvs/firewatch` again whenever opening a new terminal. Run every project
command below from the repository root so relative input and output paths
resolve correctly.

### 3. Run the coursework pipeline
```bash
# Step 1: PySpark processing, feature engineering, and EDA on the full dataset
python spark_analysis/pyspark_eda.py

# Step 2: Scala + Spark RDD transformations, actions, partition/lineage output,
#         key-value aggregation, and MEMORY_AND_DISK persistence
spark-shell --master "local[*]" -i spark_analysis/FireWatchRDD.scala

# Step 3: Train four PySpark ML classifiers and write test metrics and charts
#         This verified demo samples up to 50,000 rows from the full CSV.
python spark_analysis/pyspark_four_models.py --sample-fraction 0.01 --max-rows 50000

# Step 4: Generate EDA and temporal charts from the exported summaries
python spark_analysis/generate_visualizations.py
python spark_analysis/generate_member2_visualizations.py

# Optional: additional temporal analysis and tests
python spark_analysis/member2_temporal_analysis.py
python -m unittest tests/test_temporal_analysis.py
```

The EDA outputs are written to `outputs/data/`; charts and the PySpark model
comparison/confusion matrix are written to `outputs/charts/`. The model script
reports accuracy, weighted precision, weighted recall, and weighted F1, and
selects the best classifier by weighted F1.

### 4. Launch the web dashboard (optional)
```bash
python webapp/app.py
```
Open **[http://localhost:5000](http://localhost:5000)** in your browser. The
dashboard starts its PySpark service in the background; the first startup can
take a little time.

### Scala RDD and PySpark ML Coursework Workflow

The Scala script creates an RDD from the CSV, demonstrates `map`, `filter`,
`flatMap`, `reduceByKey`, key-value aggregation, `count`, `take`, `reduce`, and
`collect`, prints the partition count and RDD lineage, and persists intermediate
data with `MEMORY_AND_DISK`. Spark's lineage is the lazy chain of parent
transformations used to recompute partitions; an action submits that chain as a
DAG (directed acyclic graph) of stages and tasks, with shuffle operations such as
`reduceByKey` separating stages. The Spark Web UI exposes the executed DAG.
Set `FIREWATCH_DATA` to override the default CSV path.

The PySpark ML script prepares thermal, temporal, spatial, and categorical
features, splits the cached sample into 80% training and 20% testing data, and
trains exactly four binary dispatch classifiers: Logistic Regression, Decision
Tree, Random Forest, and Gradient-Boosted Trees. FRP defines whether an event
requires dispatch (>=20 MW) and is deliberately excluded from the features to
prevent target leakage. The script reports accuracy, weighted precision,
weighted recall, and weighted F1, selecting the best model by weighted F1. Its
metrics are written to `outputs/data/pyspark_model_performance.json`; comparison
and confusion-matrix charts are written under `outputs/charts/`.

---

## 📈 Model Performance Summary

| Architecture | Target Variable | Accuracy | Weighted F1 | ROC-AUC | Error / RMSE | Latency |
|---|---|---|---|---|---|---|
| **Random Forest Classifier** | Severity Tier (4-Class) | **74.72%** | **0.7309** | **0.8742** | — | **0.08 ms** |
| **HistGradientBoosting** | Severity Tier (4-Class) | **74.70%** | **0.7297** | **0.8747** | — | **0.04 ms** |
| **Random Forest Regressor** | Fire Radiative Power (MW) | — | — | $R^2 = 0.474$ | **13.45 MW** | **0.12 ms** |

---

## 📜 Documentation
For the complete technical case study and analysis, see [CASE_STUDY_REPORT.md](CASE_STUDY_REPORT.md).
