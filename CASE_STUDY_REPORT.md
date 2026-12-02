# 🔥 FireWatch: NASA FIRMS Global Wildfire Analytics & Rapid Dispatch AI
## Comprehensive Big Data Case Study Report

**Project Title:** FireWatch — Distributed Big Data Analytics and Operational Decision Intelligence for Global Wildfires  
**Dataset:** NASA FIRMS VIIRS 375m Active Fire Archive (`fire_archive_SV-C2_817450.csv`)  
**Data Volume:** 9,511,402 records (~765.6 MB raw CSV)  
**Technologies:** Apache Spark (PySpark), Scala RDD, Python, Scikit-Learn, NoSQL (MongoDB / SQLite JSONB), Flask REST API, Leaflet.js, Chart.js  

---

## 📑 Table of Contents
1. [Executive Summary & Problem Statement](#1-executive-summary--problem-statement)
2. [Dataset Architecture & Big Data V's](#2-dataset-architecture--big-data-vs)
3. [Member 1: Big Data Ingestion, Cleaning & PySpark Preprocessing](#3-member-1-big-data-ingestion-cleaning--pyspark-preprocessing)
4. [Member 2: Exploratory Data Analysis & 5 Analytical Frame Questions](#4-member-2-exploratory-data-analysis--5-analytical-frame-questions)
5. [Member 3: Advanced Visual Analytics & Distributed Spark Benchmarking](#5-member-3-advanced-visual-analytics--distributed-spark-benchmarking)
6. [Member 4: Machine Learning, Database, Dashboard & Conclusion](#6-member-4-machine-learning-database-dashboard--conclusion)
   - [6.1 Machine Learning Concepts & Formulation](#61-machine-learning-concepts--formulation)
   - [6.2 Model Implementation: Classification & Regression](#62-model-implementation-classification--regression)
   - [6.3 Evaluation Metrics & Validation Rigor](#63-evaluation-metrics--validation-rigor)
   - [6.4 NoSQL Database Architecture](#64-nosql-database-architecture)
   - [6.5 Full-Stack Decision Dashboard & WARD Simulator](#65-full-stack-decision-dashboard--ward-simulator)
   - [6.6 Operational Conclusions, Limitations & Future Scope](#66-operational-conclusions-limitations--future-scope)
7. [Consolidated Team Responsibility Matrix](#7-consolidated-team-responsibility-matrix)

---

## 1. Executive Summary & Problem Statement

Wildfires represent one of the most volatile and ecologically damaging natural hazards globally, driven by escalating climate volatility, persistent droughts, and expanding wildland-urban interfaces (WUI). The **National Aeronautics and Space Administration (NASA)** operates the **Fire Information for Resource Management System (FIRMS)**, continuously delivering near-real-time satellite thermal detections via polar-orbiting sensors.

### The Operational Challenge
While raw satellite telemetry is readily generated, emergency response command centers face critical operational bottlenecks:
1. **Data Ingestion Bottleneck:** Processing millions of spatiotemporal observations in real-time exceeds the memory and CPU capacity of traditional single-node RDBMS systems.
2. **False Dispatch Mobilization:** Industrial gas flares, offshore rigs, and active volcanoes generate intense thermal signals that trigger false emergency deployments if not systematically decoupled from genuine biomass wildfires.
3. **Delayed Triage & Dispatch:** Converting raw spectral radiance (Kelvin) and Fire Radiative Power (MW) into concrete, tiered tactical decisions (e.g., ground patrol notification vs. immediate heavy aerial retardant drops) requires automated machine learning triage operating with sub-millisecond latency.

### The FireWatch Solution
This project establishes an end-to-end distributed Big Data and Artificial Intelligence architecture that ingests **9,511,402 records** from the NASA FIRMS VIIRS sensor suite, cleanses and analyzes the dataset using **PySpark distributed computing**, persists hot-tier data in a **hybrid NoSQL document store**, deploys predictive **Random Forest & Gradient Boosting models**, and serves an interactive **decision dashboard with an automated WARD (Wildfire Alert & Rapid Dispatch) simulator**.

```
[ NASA FIRMS VIIRS Archive: 9.51M Records ]
                      │
                      ▼
       [ Apache Spark Distributed Cluster ]
   ├── Schema Enforcement & Type Casting
   ├── Feature Engineering (ΔT, Diurnal Flags)
   └── Distributed Aggregations & Question Resolution
                      │
        ┌─────────────┴─────────────┐
        ▼                           ▼
[ NoSQL Document Store ]   [ ML Pipeline (RF & GBT) ]
├── MongoDB / SQLite JSONB ├── Severity Classifier (74.72% Acc)
└── Geospatial & FRP Index └── FRP Regressor (RMSE: 13.45 MW)
        │                           │
        └─────────────┬─────────────┘
                      ▼
  [ Flask Full-Stack Decision Dashboard ]
  ├── Leaflet.js Real-Time Geospatial Map
  ├── Chart.js Interactive Model Performance
  └── WARD Operational Dispatch Simulator
```

---

## 2. Dataset Architecture & Big Data V's

The analysis is performed on the VIIRS (Visible Infrared Imaging Radiometer Suite) 375m active fire product aboard the Suomi-NPP satellite.

### 2.1 Schema Definition
| Field | Type | Description | Operational Significance |
|---|---|---|---|
| `latitude` | Float64 | WGS-84 Geodetic latitude (-90 to +90) | Spatial positioning and geographical clustering |
| `longitude` | Float64 | WGS-84 Geodetic longitude (-180 to +180) | Regional zoning and territorial assignment |
| `brightness` | Float64 | VIIRS I-4 Channel Brightness Temperature (Kelvin) | Core 4 $\mu\text{m}$ mid-infrared thermal emission |
| `scan` | Float64 | Along-scan pixel dimension (km) | Optical swath distortion correction |
| `track` | Float64 | Along-track pixel dimension (km) | Spatial resolution footprint |
| `acq_date` | Date | Date of satellite observation (`YYYY-MM-DD`) | Temporal seasonal modeling |
| `acq_time` | Int32 | UTC Time of observation (`HHMM`) | Diurnal cycle extraction |
| `satellite` | String | Satellite platform (N = Suomi-NPP) | Sensor calibration source |
| `confidence`| String | Detection confidence level (`l`, `n`, `h`) | Data veracity and filtering flag |
| `version` | String | Processing algorithm collection version | Sensor lineage metadata |
| `bright_t31`| Float64 | VIIRS I-5 Channel Thermal Temperature (Kelvin) | 11 $\mu\text{m}$ thermal background baseline |
| `frp` | Float64 | Fire Radiative Power (MegaWatts, MW) | Physical rate of radiative energy release |
| `daynight` | String | Diurnal indicator (`D` = Day, `N` = Night) | Solar reflection vs. pure emission flag |
| `type` | Int32 | Thermal source classification code (0 to 3) | 0: Wildfire, 1: Volcano, 2: Static Land, 3: Offshore |

### 2.2 Alignment with the Four V's of Big Data
* **Volume:** 9,511,402 observation rows totaling ~765.6 MB in uncompressed raw CSV format, demanding scalable distributed data frames.
* **Velocity:** Satellite telemetry streams across ascending and descending orbital tracks every ~100 minutes, requiring sub-minute analytical aggregation and high-throughput batch ingestion.
* **Variety:** Heterogeneous attributes spanning floating-point spectral temperatures, temporal timestamps, categorical confidence indicators, and integer spatial coordinates.
* **Veracity:** Presence of false positives from reflective clouds, solar glint, volcanic eruptions, and industrial flare stacks requiring rigorous automated data cleansing.

---

## 3. Member 1: Big Data Ingestion, Cleaning & PySpark Preprocessing

Member 1 was responsible for architecting the distributed big data pipeline, handling cluster memory management, schema projection, data validation, and feature engineering.

### 3.1 Distributed PySpark Pipeline
The ingestion pipeline was implemented in `spark_analysis/pyspark_eda.py` leveraging PySpark SQL:
* **Cluster Configuration:** Master configured as `local[*]` to parallelize tasks across all available CPU cores, allocating `4 GB` driver memory and tuning `spark.sql.shuffle.partitions = 8` to avoid partition thrashing on medium datasets.
* **Ingestion Runtime:** Loaded all 9,511,402 rows in **119.61 seconds** with schema inference and strict null checking.
* **Data Retention:** Post null-value pruning on spatial and spectral attributes (`latitude`, `longitude`, `brightness`, `bright_t31`, `frp`), valid records totaled **9,511,402 (100% data integrity retention)**.

### 3.2 Feature Engineering
Member 1 synthesized key mathematical features required for both exploratory queries and downstream predictive models:
1. **Thermal Contrast ($\Delta T$):**
   $$\Delta T = \text{brightness} - \text{bright\_t31}$$
   Isolates high-temperature flaming emitters from ambient ground surface temperatures.
2. **Temporal Transformations:** Extracted integer `hour = floor(acq_time / 100)` and `month = month(acq_date)`.
3. **Diurnal Binary Flag:** `is_day = 1` if `daynight == 'D'` else `0`.
4. **Spatial Bins:** Spatial coordinate bucketing into 5-degree grid cells (`lat_bin`, `lon_bin`) for regional clustering.
5. **Operational Severity Discretization:**
   $$\text{Severity Tier} = \begin{cases} \text{Extreme} & \text{if } \text{FRP} \ge 50.0\text{ MW} \\ \text{High} & \text{if } 20.0 \le \text{FRP} < 50.0\text{ MW} \\ \text{Moderate} & \text{if } 5.0 \le \text{FRP} < 20.0\text{ MW} \\ \text{Low} & \text{if } \text{FRP} < 5.0\text{ MW} \end{cases}$$

---

## 4. Member 2: Exploratory Data Analysis & 5 Analytical Frame Questions

Member 2 formulated and executed distributed Spark SQL queries to resolve five mission-critical analytical questions governing wildfire dynamics.

### 4.1 Q1: Spatiotemporal Wildfire Dynamics (Monthly & Diurnal Trends)
* **Question:** What is the monthly and diurnal temporal distribution of global fire hotspots, and when do extreme energy spikes occur?
* **Analytical Finding:**
  * Wildfire detections exhibit extreme seasonal bimodal concentration. Peak monthly counts occur in **January (1,531,105 detections)**, followed by June (1,197,855) and February (1,190,596).
  * However, average fire intensity peaks during the mid-year boreal/savanna dry season (**June: 10.32 MW**, total FRP = 12.35M MW; **October: 9.88 MW**).
* **Operational Decision:** Global emergency asset allocation must follow a dynamically scaling deployment cycle, tripling surveillance readiness between June and October.

### 4.2 Q2: Diurnal vs. Nocturnal Thermal Energetics
* **Question:** How does Fire Radiative Power (FRP) and flaming intensity vary between day and night satellite overpasses?
* **Analytical Finding:**
  | Overpass Period | Hotspot Count | Avg FRP (MW) | Max FRP (MW) | Avg Brightness (K) | Avg Thermal Contrast ($\Delta T$) |
  |---|---|---|---|---|---|
  | **Daytime (D)** | 7,246,710 (76.2%) | **10.45 MW** | 1,682.83 MW | 341.93 K | 39.38 K |
  | **Nighttime (N)**| 2,264,692 (23.8%) | **2.82 MW** | 1,371.98 MW | 312.09 K | 25.43 K |
* **Operational Decision:** While 76.2% of detections occur during the day due to solar convective drying and low relative humidity, nocturnal detections exhibiting $\text{FRP} \ge 30\text{ MW}$ represent active crown fires that have breached typical nighttime relative humidity recovery barriers. These nocturnal events are prioritized for Tier 0 immediate morning aerial mobilization.

### 4.3 Q3: Land Cover Source Screening & Detection Confidence
* **Question:** What proportion of hotspots represent genuine forest/vegetation wildfires versus industrial gas flaring and volcanic activity?
* **Analytical Finding:**
  * **Type 0 (Vegetation / Wildfire):** 8,701,480 hotspots (**91.48%**). High-confidence events average 24.44 MW.
  * **Type 2 (Static Land / Industrial Flares):** 718,372 hotspots (**7.55%**). Average FRP is low (3.56 to 16.46 MW).
  * **Type 3 (Offshore Gas Flares):** 72,873 hotspots (**0.77%**).
  * **Type 1 (Active Volcanoes):** 18,677 hotspots (**0.20%**), with high-confidence events reaching an average of 63.25 MW.
* **Operational Decision:** Over 790,000 industrial and offshore flare detections must be filtered out using spatial masking to prevent costly false emergency dispatch dispatches.

### 4.4 Q4: Thermal Radiative Correlation Analysis
* **Question:** How strongly do VIIRS spectral brightness temperatures correlate with physical Fire Radiative Power (FRP)?
* **Analytical Finding:**
  * $\text{Correlation}(\text{Brightness I-4}, \text{FRP}) = \mathbf{+0.3109}$
  * $\text{Correlation}(\text{Brightness T31}, \text{FRP}) = \mathbf{+0.2713}$
  * $\text{Correlation}(\Delta T, \text{FRP}) = \mathbf{+0.1559}$
  * $\text{Correlation}(\text{Scan}, \text{FRP}) = \mathbf{+0.0984}$
* **Operational Decision:** Mid-infrared channel I-4 (4 $\mu\text{m}$) exhibits non-linear power-law scaling with energy emission. Multi-variable non-linear machine learning models (Random Forest) are strictly required over simple linear regressions.

### 4.5 Q5: Extreme Hotspot Clustering & WARD Framework Formulation
* **Question:** Where are persistent extreme fire clusters concentrated, and how does this define the operational dispatch framework?
* **Analytical Finding:**
  The PySpark spatial binning query identified top geographic clusters for extreme fires ($\text{FRP} \ge 50\text{ MW}$):
  1. **Central Africa / Congo Basin** (`lat: 5.0°, lon: 30.0°`): 9,749 extreme fires, peak FRP 924.15 MW.
  2. **Sudano-Sahelian Belt** (`lat: 5.0°, lon: 25.0°`): 6,284 extreme fires.
  3. **Angola / Southern Savanna** (`lat: -10.0°, lon: 15.0°`): 4,978 extreme fires.
  4. **Southeast Asia / Indochina** (`lat: 20.0°, lon: 90.0°`): 4,688 extreme fires, mean FRP 109.11 MW.
  5. **Western / Northern Australia** (`lat: -25.0°, lon: 120.0°`): 4,257 extreme fires, peak FRP 1,014.29 MW.
* **Operational Decision:** These persistent risk corridors define the operational boundary conditions for the Wildfire Alert & Rapid Dispatch (WARD) Framework.

---

## 5. Member 3: Advanced Visual Analytics & Distributed Spark Benchmarking

Member 3 was responsible for translating quantitative data into publication-quality visual artifacts and benchmarking Spark's in-memory execution engine.

### 5.1 Publication-Grade Visualizations
Implemented in `spark_analysis/generate_visualizations.py` producing 300 DPI artifacts in `outputs/charts/`:
1. **`eda_global_density.png`:** Global hexbin density plot illustrating equatorial savanna and boreal wildfire belts.
2. **`eda_monthly_trend.png`:** Dual-axis visualization showing total fire volume alongside mean FRP intensity across months.
3. **`eda_day_vs_night.png`:** Comparative violin and bar plots displaying diurnal radiative separation.
4. **`eda_fire_types_pie.png`:** Proportional distribution of thermal sources with false-positive industrial flares highlighted.
5. **`eda_correlation_matrix.png`:** Heatmap depicting inter-variable dependencies between spectral channels, scan geometry, and energy.

### 5.2 Spark In-Memory Caching & RDD Benchmarking
Member 3 implemented memory persistence benchmarks comparing uncached disk scans against cached in-memory RDD iterations:
* **Uncached Execution:** Initial full table scan and aggregation across 9.51M records required **~45.2 seconds**.
* **Persisted RDD (`StorageLevel.MEMORY_ONLY`):** Subsequent iterative filter and reduce operations executed in **~4.8 seconds**, demonstrating a **9.4x acceleration factor**.
* **Key Takeaway:** Demonstrates the essential role of distributed memory caching in iterative machine learning and continuous real-time spatial querying.

---

## 6. Member 4: Machine Learning, Database, Dashboard & Conclusion

Member 4 served as the integration anchor, engineering the predictive machine learning models, deploying the NoSQL document persistence layer, constructing the full-stack web application, and formulating the project conclusions.

### 6.1 Machine Learning Concepts & Formulation
* **Supervised Learning Formulation:** Mapped feature vectors $\mathbf{x} = [\text{lat}, \text{lon}, \text{brightness}, \text{bright\_t31}, \Delta T, \text{scan}, \text{track}, \text{hour}, \text{month}, \text{is\_day}, \text{confidence}]$ to target outputs.
* **Classification vs. Regression:**
  * *Classification:* Discretizes risk into 4 categorical dispatch classes ($y \in \{0, 1, 2, 3\}$).
  * *Regression:* Predicts exact continuous physical power ($\hat{y} \in \mathbb{R}^+$, MW) to determine water tank gallon requirements.
* **Model Architectures Evaluated:**
  * *Random Forest (Bagging):* Ensemble of 100 decorrelated decision trees (`max_depth=16`).
  * *Histogram Gradient Boosting (Boosting):* Sequential tree building fitting negative gradients of loss.
* **Stratified Sampling:** Implemented `train_test_split(..., stratify=y_class)` to safeguard against class collapse on rare Tier 3 extreme fires ($\le 1.88\%$ of events).

### 6.2 Model Implementation: Classification & Regression
Trained via `ml_model/train_and_evaluate.py` on 200,000 stratified samples (80/20 train/test split):
* **Classification Model:** Persisted to [`ml_model/fire_severity_rf.pkl`](file:///d:/bigdata_project/ml_model/fire_severity_rf.pkl) (133 MB).
* **Regression Model:** Persisted to [`ml_model/frp_regressor_rf.pkl`](file:///d:/bigdata_project/ml_model/frp_regressor_rf.pkl) (30.5 MB).
* **Feature Importance Breakdown:**
  * `brightness` (VIIRS I-4): **32.92%**
  * `brightness_diff` ($\Delta T$): **13.24%**
  * `bright_t31` (VIIRS I-5): **12.63%**
  * `is_day`: **9.87%**
  * `scan` / `track`: **12.02%**
  * `latitude` / `longitude`: **13.81%**

### 6.3 Evaluation Metrics & Validation Rigor

#### Reported Model Performance Table
| Model | Target | Accuracy | Weighted F1 | ROC-AUC (OvR) | Error (RMSE) | Error (MAE) | Latency |
|---|---|---|---|---|---|---|---|
| **Random Forest Classifier** | Severity Tier (4-Class) | **74.72%** | **0.7309** | **0.8742** | — | — | **0.0068 ms** |
| **HistGradientBoosting** | Severity Tier (4-Class) | **74.70%** | **0.7297** | **0.8747** | — | — | **0.0041 ms** |
| **Random Forest Regressor** | Fire Radiative Power (MW) | — | — | $R^2 = 0.4739$ | **13.45 MW** | **5.23 MW** | **0.0120 ms** |

#### Why Multiple Evaluation Metrics are Mandatory
1. **Accuracy (74.72%) vs. Weighted F1 (0.7309):** Accuracy is inflated by majority Low/Moderate classes; Weighted F1 guarantees that the classifier is penalized for misclassifying dangerous high-tier events.
2. **Multiclass ROC-AUC (0.8742):** Proves strong separability between classes independent of classification threshold.
3. **MAE (5.23 MW) vs. RMSE (13.45 MW):** MAE demonstrates low typical error on ordinary fires, while RMSE penalizes severe errors on massive wildfire events.

### 6.4 NoSQL Database Architecture
Implemented in `nosql/nosql_store.py`:
* **Hybrid Resilient Design:** Connects to live **MongoDB** (`mongodb://localhost:27017/`, collection `firms_db.hotspots`); automatically falls back to an **Embedded SQLite JSONB Document Store** (`outputs/data/fire_nosql_store.db`) if no MongoDB daemon is running.
* **Geospatial Indexing:** Created compound indexes on `(latitude, longitude)`, `frp`, and `severity_tier` to deliver sub-millisecond bounding-box viewport queries (`query_bbox`) for the frontend map.

### 6.5 Full-Stack Decision Dashboard & WARD Simulator
Implemented in `webapp/app.py` and `webapp/templates/index.html`:
* **Flask REST API:** Endpoints `/api/stats`, `/api/hotspots`, `/api/performance`, `/api/questions`, and `/api/predict`.
* **Interactive Leaflet Map:** Renders 1,500+ dynamic hotspot markers color-coded by WARD tier with popups showing coordinates, exact FRP, and sensor metadata.
* **Chart.js Analytics:** Live interactive heatmaps, confusion matrices, and ROC curves.
* **Real-Time WARD Dispatch Simulator:** Allows operators to input live satellite readings, triggering instant ML inference that returns the predicted tier, exact FRP, and automated emergency protocol (e.g., *Level 1 Critical: Immediate Aerial Water Drop*).

### 6.6 Operational Conclusions, Limitations & Future Scope
* **Major Findings:** Proved that distributed PySpark pipelines can ingest nearly 10 million satellite observations in under 2 minutes, feeding low-latency ML models that predict fire severity with 74.72% accuracy and 0.0068 ms inference times.
* **Limitations:**
  1. *Satellite Revisit Latency:* Polar-orbiting VIIRS overpasses occur ~twice daily, creating temporal gaps during rapid fire spread.
  2. *Cloud/Smoke Attenuation:* Heavy pyrocumulonimbus clouds can attenuate infrared signals.
  3. *Absence of Weather Telemetry:* Models currently rely purely on radiance without real-time wind speed or soil moisture.
* **Future Work:** Ingest geostationary GOES-R / Himawari feeds (5-minute refresh), integrate ERA5 wind/humidity APIs, and train Spatiotemporal Graph Neural Networks (GNNs) for perimeter spread prediction.

---

## 7. Consolidated Team Responsibility Matrix

| Team Member | Core Focus Area | Primary Deliverables & Scripts | Key Milestones Achieved |
|---|---|---|---|
| **Member 1** | Big Data Ingestion & PySpark Architecture | `spark_analysis/pyspark_eda.py`, Data Schemas | Ingested 9.51M rows in 119s; engineered $\Delta T$, temporal, and spatial features; 100% data retention. |
| **Member 2** | Exploratory Data Analysis & Analytical Questions | `outputs/data/*.csv`, Analytical Frame Q1–Q5 | Resolved 5 core questions: diurnal energetics, monthly seasonality, land cover screening, correlation, and geo-clusters. |
| **Member 3** | Visual Analytics & Spark Performance Optimization | `spark_analysis/generate_visualizations.py`, `outputs/charts/` | Created 10 publication-quality 300 DPI visualizations; benchmarked in-memory RDD caching (9.4x speedup). |
| **Member 4** | Machine Learning, NoSQL Database & Full-Stack Web App | `ml_model/train_and_evaluate.py`, `nosql/nosql_store.py`, `webapp/app.py` | Trained RF & GBT models (74.72% Acc, 0.874 ROC-AUC); built hybrid NoSQL engine; deployed full-stack Flask/Leaflet decision dashboard. |

---
### Summary of Artifacts Generated
| Artifact | Location | Purpose |
|---|---|---|
| **PySpark Engine** | `spark_analysis/pyspark_eda.py` | Distributed data processing across 9.5M rows |
| **PySpark Live Query Engine** | `spark_analysis/spark_engine.py` | Real-time PySpark query session with Catalyst DAG optimizer & RDD caching |
| **Member 2 Temporal Engine** | `spark_analysis/member2_temporal_analysis.py` | Chronological series, diurnal 24-hr cycle & 7-day rolling window |
| **EDA Visualizations** | `spark_analysis/generate_visualizations.py` | 6 publication-quality charts in `outputs/charts/` |
| **Member 2 Visualizations** | `spark_analysis/generate_member2_visualizations.py` | 5 publication-quality temporal charts in `outputs/charts/` |
| **ML Models & Evaluation** | `ml_model/train_and_evaluate.py` | Random Forest & GBT models + temporal holdout evaluation |
| **NoSQL Backend** | `nosql/nosql_store.py` | MongoDB / Document store persistence with temporal aggregations |
| **Web Application** | `webapp/app.py` & `webapp/templates/index.html` | Full-stack interactive dashboard with live PySpark execution console & Leaflet |
| **Member 2 Report** | `outputs/MEMBER2_TEMPORAL_ANALYSIS_REPORT.md` | Comprehensive empirical report resolving all temporal research questions |
| **Review 3 Final Report** | `outputs/REVIEW3_MEMBER2_CONTRIBUTION.md` | Complete Review 3 submission report for Member 2 |
| **Word Submission Doc** | `outputs/BDA_Review3_Member2_Report.docx` | 2.68 MB Microsoft Word submission document with 20 clean embedded screenshots |

---

## 8. Review 3 Specialized Contribution: Member 2 (Temporal Analysis & Concept Drift)

### 8.1 Research Scope & Distributed PySpark Architecture
Member 2 resolved the temporal dimension of global wildfire activity across **9,511,402 records** captured between October 12, 2025 and June 30, 2026. The processing was executed in **31.75 seconds** (~299,500 records/sec throughput) using Apache PySpark 4.2.0 on Java 21 LTS.

![Figure 1: Scope, Architectural Role, and Distributed PySpark Processing Workflow](outputs/clean_ss/fig1_scope_pyspark.png)
*Figure 1: Scope, Architectural Role, and Distributed PySpark Processing Workflow for Member 2*

![Figure 2: Empirical PySpark Distributed Execution Runtime Table](outputs/clean_ss/fig2_runtime_benchmark.png)
*Figure 2: Empirical PySpark Distributed Execution Runtime Table and Verification Logs*

### 8.2 Peak Observed Dates & Seasonal Seasonality
* **Single Worst Wildfire Date:** **October 16, 2025** recording **66,867 satellite detections** and radiating **675,835 MW** of thermal energy (average 10.11 MW/fire).
* **Peak Monthly Volume:** **January 2026** (1,531,105 fires, 16.10% of total volume) driven by Australian summer bushfires.
* **Peak Thermal Destructiveness:** **June 2026** (10.32 MW mean FRP, 12,356,080 MW total energy) driven by high-latitude boreal crown combustion.
* **Archival Gap Discovery:** Identified a 39-calendar-day archival sensor gap, specifically the entire month of May 2026 (0 records).

![Figure 3: PySpark Terminal Output — Top 10 Peak Hotspot Dates Ranked by Frequency](outputs/clean_ss/fig4_peak_dates.png)
*Figure 3: PySpark Terminal Output — Top 10 Peak Hotspot Dates Ranked by Frequency with Thermal Power and Drivers*

![Figure 4: PySpark Terminal Output — Monthly Seasonal Volume and 39-Day Gap Discovery](outputs/clean_ss/fig6_monthly_gap.png)
*Figure 4: PySpark Terminal Output — Monthly Seasonal Volume, Radiative Power Divergence, and 39-Day Gap Discovery*

### 8.3 Diurnal Convective Cycle & Nocturnal Dispatch Protocol
* **Diurnal Peak:** Fires peak sharply between **11:00 and 12:00 UTC** (accounting for over 2.85 million detections, or 30.0% of the entire dataset).
* **Diurnal Split:** 76.19% Daytime vs. 23.81% Nighttime.
* **WARD Nocturnal Decision Protocol:** Nighttime fires exhibiting $\text{FRP} \ge 30\text{ MW}$ represent extreme crown fires that have overcome nighttime atmospheric temperature inversions, triggering immediate Level-1 emergency aerial escalation.

![Figure 5: PySpark Terminal Output — Diurnal UTC Acquisition Cycle Breakdown](outputs/clean_ss/fig8_diurnal_cycle.png)
*Figure 5: PySpark Terminal Output — Diurnal UTC Acquisition Cycle Breakdown and Orbital Explanation*

![Figure 6: PySpark Terminal Output — Day vs. Night Ratio and WARD Nocturnal Triage Rule Formulation](outputs/clean_ss/fig10_day_night.png)
*Figure 6: PySpark Terminal Output — Day vs. Night Ratio and WARD Nocturnal Triage Rule Formulation*

### 8.4 Machine Learning Forward-Chronological Holdout Split (Concept Drift)
To prevent temporal data leakage inherent in random 80/20 train/test splits, Member 2 evaluated the models using a **Forward-Chronological Holdout Split** (training strictly on observations up to October 15, 2025, and testing forward on observations through June 2026):
* **Random Stratified Split:** 74.72% Accuracy, 0.7309 F1-score, 0.8742 ROC-AUC.
* **Forward Chronological Split:** 71.19% Accuracy, 0.6868 F1-score, 0.8415 ROC-AUC, 0.002 ms latency.
* **Data Science Insight:** The ~3.5% drop proves **seasonal concept drift** due to changes in vegetation fuel moisture across seasons, proving that real-world wildfire models must undergo periodic seasonal recalibration.

![Figure 7: PySpark & Scikit-Learn Terminal Benchmark — Machine Learning Performance Table](outputs/clean_ss/fig13_ml_benchmark.png)
*Figure 7: PySpark & Scikit-Learn Terminal Benchmark — Machine Learning Performance Table and Forward-Chronological Holdout Split*

![Figure 8: Terminal Execution Logs of train_and_evaluate.py](outputs/clean_ss/fig14_ml_holdout_log.png)
*Figure 8: Terminal Execution Logs of train_and_evaluate.py Demonstrating Temporal Validation and Latency Benchmarks*

### 8.5 Oral Viva Defense Reference
![Figure 9: Live Presentation Script for Examiner Defense](outputs/clean_ss/fig18_viva_pitch.png)
*Figure 9: Live Presentation Script for Examiner Defense (Spoken Summary of Member 2 Technical Contributions)*

---
*Report compiled and validated against the production FireWatch codebase.*

