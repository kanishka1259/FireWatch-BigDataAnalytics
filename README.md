# 🔥 FireWatch: NASA FIRMS Big Data Analytics & Wildfire Dispatch AI

[![Live Demo](https://img.shields.io/badge/Live%20Demo-Render.com-ff4500?style=for-the-badge&logo=render&logoColor=white)](https://firewatch-bigdataanalytics.onrender.com/)
[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Flask](https://img.shields.io/badge/Flask-Multi--Page%20App-000000?style=for-the-badge&logo=flask&logoColor=white)](https://flask.palletsprojects.com/)

> **🌐 Live Deployed Application:** **https://firewatch-bigdataanalytics.onrender.com/**
>
> *(Hosted on Render Free Tier — first request may take ~30–50 seconds to wake up if idle. Live PySpark SQL runs in local/Docker mode with `ENABLE_SPARK=true`.)*

An end-to-end Big Data & Machine Learning case study processing **9,511,402 satellite telemetry records (~730 MB)** from the **NASA FIRMS (VIIRS / MODIS)** global fire archive. Featuring distributed **PySpark** & **Scala RDD** analytics, an operational **Wildfire Alert & Rapid Dispatch (WARD)** decision framework, four production binary dispatch classifiers plus a continuous FRP energy regressor, an embedded **NoSQL JSONB document store**, and a **multi-page Flask + Leaflet.js + Chart.js** web platform.

---

## 🌐 Live Multi-Page Web Dashboard

Each feature has its own dedicated page with a shared glassmorphic navigation bar:

| Page | Live URL | Description |
| :--- | :--- | :--- |
| **🏠 Overview Hub** | https://firewatch-bigdataanalytics.onrender.com/ | Global KPI summary cards (9.51M records, extreme hotspots, mean FRP, ML accuracy) and quick-launch module cards |
| **⚡ Spark SQL Studio** | https://firewatch-bigdataanalytics.onrender.com/spark | Live PySpark SQL query console, Catalyst physical DAG plan viewer, analytical presets, and in-memory caching benchmark *(live locally / Docker)* |
| **🌍 Global Fire Map** | https://firewatch-bigdataanalytics.onrender.com/map | Full-width interactive Leaflet.js map with Satellite, Dark Canvas, and OpenStreetMap layers + real-time FRP severity filters |
| **🚀 Dispatch Simulator** | https://firewatch-bigdataanalytics.onrender.com/simulator | Real-time WARD ML inference simulator comparing all 4 classifiers simultaneously with cross-model consensus and predicted FRP (MW) |
| **📋 WARD Protocols** | https://firewatch-bigdataanalytics.onrender.com/protocols | Interactive 5-protocol operational intelligence console + full grid comparison mode |
| **📊 Analytics & Gallery** | https://firewatch-bigdataanalytics.onrender.com/analytics | Interactive Chart.js monthly, diurnal UTC (00–23), and top-date visualizations + 300-DPI publication chart lightbox |
| **🧠 ML Models Scorecard** | https://firewatch-bigdataanalytics.onrender.com/models | Full benchmark comparison tables for both scikit-learn (`ml_model/`) and PySpark MLlib (`spark_analysis/`) classifiers |

---

## 🌟 Key Features

- **Distributed Big Data Processing**: Ingests, cleans, and aggregates **9,511,402 NASA FIRMS records** using PySpark SQL, Catalyst optimization, and Scala RDD lineage (`FireWatchRDD.scala`).
- **5 Core Analytical Questions**: Resolves global spatiotemporal seasonality, diurnal vs. nocturnal energetics, land-cover vs. industrial flare screening, spectral radiative contrast ($\Delta T$), and extreme hotspot triage.
- **WARD Autonomous Dispatch Framework**: Maps physical fire parameters to four operational response tiers — **Tier 0** ($\ge 50\text{ MW}$ aerial water/retardant drop), **Tier 1** ($20\text{–}50\text{ MW}$ ground brigade), **Tier 2** ($5\text{–}20\text{ MW}$ ranger watch), and **Tier 3** ($< 5\text{ MW}$ satellite monitoring).
- **Dual ML Benchmarking Suite**:
  - **4 Standalone Production Classifiers (`ml_model/`)**: HistGBDT (`93.09%`), Random Forest (`93.00%`), CART Decision Tree (`92.58%`), and Scaled Logistic Regression (`92.27%`) — all exceeding the `90%` benchmark — plus a continuous **Random Forest FRP Regressor** ($R^2 = 0.4736$, RMSE `13.45 MW`).
  - **4 Distributed PySpark MLlib Classifiers (`spark_analysis/pyspark_four_models.py`)**: Trained on `200,000` sampled rows (`159,826` train / `40,174` test) with FRP strictly excluded from features to prevent target leakage.
- **NoSQL Document Store**: Supports live MongoDB (`localhost:27017`) with an automatic high-speed embedded **SQLite JSONB** document store fallback (`outputs/data/fire_nosql_store.db`) with geospatial and severity indexes.
- **Cloud-Ready Deployment**: Configured for zero-Docker free deployment on **Render.com** (`render.yaml` + `requirements-render.txt` with graceful offline PySpark fallback) as well as full **Docker** deployment (`Dockerfile`).

---

## 🏗️ System Architecture

```text
[NASA FIRMS Raw VIIRS / MODIS Archive] (9,511,402 Records, ~730 MB)
                         │
                         ▼
         [PySpark & Scala RDD Distributed Engine]
       ├── Schema Casting, Null Filtering & Feature Engineering
       ├── Thermal Contrast ΔT = (Brightness - Bright_T31)
       ├── Temporal Window & Diurnal UTC Aggregations
       └── PySpark MLlib 4-Model Distributed Classifier Pipeline
                         │
         ┌───────────────┴───────────────┐
         ▼                               ▼
 [Aggregated CSV/JSON & Charts]   [Scikit-Learn ML Suite (ml_model/)]
         │                        ├── HistGBDT (93.09% Acc)
         │                        ├── Random Forest (93.00% Acc)
         ▼                        ├── Decision Tree CART (92.58% Acc)
 [NoSQL Document Store]           ├── Logistic Regression (92.27% Acc)
 (MongoDB / SQLite JSONB)         └── Continuous FRP Regressor (RF)
         │                               │
         └───────────────┬───────────────┘
                         ▼
        [Multi-Page Flask Full-Stack Web App]
       ├── 7 Dedicated Pages (/, /spark, /map, /simulator, /protocols, /analytics, /models)
       ├── REST APIs (/api/hotspots, /api/predict, /api/temporal, /api/performance, /api/spark/*)
       └── Deployed Live at https://firewatch-bigdataanalytics.onrender.com/
```

---

## 📊 Analytical Findings (5 Frame Questions)

1. **Spatiotemporal Wildfire Dynamics**: Peak monthly volume reached **1.53M hotspots in January 2026**, while peak average radiative energy occurred in **June 2026 (10.32 MW)**; the single busiest observed date was **2025-10-16 (66,867 hotspots, 675.8K MW total FRP)**.
2. **Diurnal vs. Nocturnal Thermal Energetics**: **76.2%** of detections occur during daytime (7.25M) vs. **23.8%** at night (2.26M), peaking at **11:00–12:00 UTC**; nocturnal events with $\text{FRP} \ge 30\text{ MW}$ signify aggressive crown fires breaching nighttime humidity barriers.
3. **Land Cover Source & Flare Screening**: **90.1%** of detections are vegetation wildfires while **8.9%** are static industrial gas flares — applying spatial exclusion masks prevents false emergency mobilizations.
4. **Spectral Radiative Flux Calibration**: VIIRS Channel I-4 ($3.74\,\mu\text{m}$) brightness and the thermal differential $\Delta T = \text{Brightness} - \text{Bright\_T31}$ show strong correlation ($r = +0.658$) with physical FRP.
5. **WARD Autonomous Rapid Dispatch**: Four-tier triage protocol mapping predicted severity and FRP directly to aerial, ground, ranger, or satellite-only responses.

---

## 📈 Model Performance Summary

### Production Classifiers & Regressor (`ml_model/` — 80/20 Stratified Split)

| Architecture | Script | Target | Accuracy | Weighted F1 | ROC-AUC / RMSE | Latency |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: |
| **HistGradientBoosting (HistGBDT)** | `ml_model/04_gradient_boosting.py` | Dispatch Alert ($\text{FRP} \ge 20\text{ MW}$) | **93.09%** | **0.9132** | **0.8824** | 0.0031 ms |
| **Random Forest Classifier** | `ml_model/03_random_forest.py` | Dispatch Alert ($\text{FRP} \ge 20\text{ MW}$) | **93.00%** | **0.9105** | **0.8770** | 0.0043 ms |
| **CART Decision Tree** | `ml_model/02_decision_tree.py` | Dispatch Alert ($\text{FRP} \ge 20\text{ MW}$) | **92.58%** | **0.9028** | **0.8277** | 0.0002 ms |
| **Logistic Regression (L2 Scaled)** | `ml_model/01_logistic_regression.py` | Dispatch Alert ($\text{FRP} \ge 20\text{ MW}$) | **92.27%** | **0.8925** | **0.8101** | 0.0003 ms |
| **Random Forest FRP Regressor** | `ml_model/frp_regressor_rf.pkl` | Continuous FRP (MW) | $R^2 = 0.4736$ | — | RMSE `13.45 MW` | 0.0068 ms |

### Distributed PySpark MLlib Benchmark (`spark_analysis/pyspark_four_models.py` — 200K Sampled Rows)

| PySpark MLlib Classifier | Accuracy | Weighted Precision | Weighted Recall | Weighted F1 | Train Time |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Random Forest** *(Best F1)* | **92.66%** | 91.30% | 92.66% | **0.9049** | 45.64 s |
| **Gradient-Boosted Trees** | 92.62% | 91.24% | 92.62% | 0.9040 | 21.56 s |
| **Decision Tree** | 92.30% | 90.34% | 92.30% | 0.9027 | 7.59 s |
| **Logistic Regression** | 92.18% | 91.44% | 92.18% | 0.8889 | 8.00 s |

---

## 🔌 REST API Endpoints

| Endpoint | Method | Purpose |
| :--- | :---: | :--- |
| `/api/hotspots?limit=1200` | `GET` | Fetch geospatial fire hotspots from the NoSQL store (supports `tier` & `min_frp` filters) |
| `/api/predict` | `POST` | Run real-time multi-model WARD inference & FRP regression on satellite sensor telemetry |
| `/api/temporal` | `GET` | Retrieve monthly, hourly UTC, and top-date temporal aggregations |
| `/api/performance` | `GET` | Fetch model benchmark metrics and metadata |
| `/api/charts/<filename>` | `GET` | Serve 300-DPI publication PNG charts from `outputs/charts/` |
| `/api/spark/status` | `GET` | Check live PySpark cluster status, master, parallelism, and Web UI URL |
| `/api/spark/sql` | `POST` | Execute Spark SQL queries against the `fire_records` view and return Catalyst DAG plans |
| `/api/spark/preset` | `POST` | Run pre-built Spark analytical queries (`diurnal_analysis`, `extreme_fires`, etc.) |
| `/api/spark/benchmark` | `GET` | Run uncached disk scan vs. `MEMORY_ONLY` Spark caching speedup benchmark |

---

## 🚀 Running Locally

### Prerequisites
- **Python 3.10+** (3.11 recommended)
- **Java 17+** (required only when running PySpark locally)
- **MongoDB** is optional (falls back automatically to embedded SQLite JSONB)

### 1. Run the Web Dashboard (Windows PowerShell)
```powershell
cd d:\bigdata_project
pip install -r requirements.txt
python webapp\app.py
```
- **Web App**: http://127.0.0.1:5000
- **PySpark Web UI**: http://localhost:4040

To run in lightweight mode without starting the PySpark JVM:
```powershell
$env:ENABLE_SPARK="false"
python webapp\app.py
```

### 2. Run the Full Big Data & Coursework Pipeline (Ubuntu / WSL or PowerShell)
```bash
# Step 1: PySpark preprocessing, feature engineering, and EDA on the full 9.51M dataset
python spark_analysis/pyspark_eda.py

# Step 2: Scala + Spark RDD transformations, actions, lineage, and MEMORY_AND_DISK persistence
spark-shell --master "local[*]" -i spark_analysis/FireWatchRDD.scala

# Step 3: Train 4 PySpark MLlib classifiers and export JSON metrics + comparison/confusion charts
python spark_analysis/pyspark_four_models.py

# Step 4: Generate publication-grade EDA and temporal charts (300 DPI)
python spark_analysis/generate_visualizations.py
python spark_analysis/generate_member2_visualizations.py

# Optional: Run temporal analysis unit tests
python -m unittest tests/test_temporal_analysis.py
```

---

## ☁️ Deployment

The production web app is deployed for free on **Render.com** at **https://firewatch-bigdataanalytics.onrender.com/** using:
- **Blueprint**: [render.yaml](render.yaml)
- **Lightweight Dependencies**: [requirements-render.txt](requirements-render.txt)
- **Start Command**: `gunicorn -w 1 --threads 4 --timeout 120 --bind 0.0.0.0:$PORT webapp.app:app`
- **Environment Variables**: `ENABLE_SPARK=false`, `PYTHON_VERSION=3.11.11`

For full deployment steps (including Docker deployment with live PySpark enabled), see [DEPLOY.md](DEPLOY.md) and [Dockerfile](Dockerfile).

---

## 📁 Repository Structure

```text
├── webapp/
│   ├── app.py                  # Multi-page Flask app & REST APIs (with optional PySpark fallback)
│   ├── static/css/style.css    # Shared dark-mode glassmorphic stylesheet
│   ├── static/videos/          # Ambient NASA Earth orbit background video
│   └── templates/              # base.html + 7 dedicated feature pages
├── spark_analysis/
│   ├── spark_engine.py         # Singleton PySpark live SQL & caching benchmark engine
│   ├── pyspark_four_models.py  # Distributed 4-classifier PySpark MLlib pipeline
│   ├── pyspark_eda.py          # Full-dataset PySpark EDA pipeline
│   ├── FireWatchRDD.scala      # Scala RDD transformations, lineage & persistence
│   └── member2_temporal_analysis.py
├── ml_model/                   # 4 trained binary classifiers (.pkl) + FRP regressor (.pkl)
├── nosql/nosql_store.py        # MongoDB + SQLite JSONB document store
├── outputs/
│   ├── data/                   # Aggregated CSV/JSON metrics & embedded SQLite DB
│   └── charts/                 # 300-DPI publication & ML comparison charts
├── render.yaml                 # Render.com Free Tier configuration
├── requirements-render.txt     # Lightweight cloud Python dependencies
├── requirements.txt            # Full local/Docker dependencies (including PySpark)
├── Dockerfile                  # Full container with OpenJDK 17 + PySpark + Gunicorn
├── DEPLOY.md                   # Step-by-step deployment guide
├── CASE_STUDY_REPORT.md        # Complete technical case study report
└── PROJECT_DOCUMENTATION.md    # Detailed project documentation
```

---

## 📜 Documentation
- Technical Case Study Report: [CASE_STUDY_REPORT.md](CASE_STUDY_REPORT.md)
- Project Architecture & Documentation: [PROJECT_DOCUMENTATION.md](PROJECT_DOCUMENTATION.md)
- Deployment Guide: [DEPLOY.md](DEPLOY.md)
