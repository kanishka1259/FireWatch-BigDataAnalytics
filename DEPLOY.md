# Deployment Guide — NASA FIRMS Wildfire AI & Analytics

The best-fit deployment for this project is **Docker on Hugging Face Spaces (Free Tier: 16 GB RAM, 2 vCPUs)** because it includes OpenJDK 17 + enough memory to run **live PySpark SQL (`/spark`)** alongside the **4 ML models** and **Leaflet Global Map**.

The same `Dockerfile` also works unchanged on **Google Cloud Run**, **Railway**, **Render (4 GB+ plan)**, or any **VPS**.

---

## Deploy to Hugging Face Spaces (Free, Full PySpark)

### 1. Create a Space
1. Go to https://huggingface.co/new-space
2. Choose a Space name (e.g. `nasa-firms-wildfire-ai`)
3. Select **SDK: Docker** → **Blank**
4. Select **Hardware: CPU basic (2 vCPU · 16 GB RAM · Free)**
5. Click **Create Space**

### 2. Push the Project with Git LFS
Hugging Face Spaces supports Git LFS for large datasets and model files (`fire_archive_SV-C2_817450.csv`, `ml_model/*.pkl`, `outputs/data/fire_nosql_store.db`).

From `d:\bigdata_project` in PowerShell:

```powershell
# 1. Install Git LFS once if not installed (https://git-lfs.com)
git lfs install

# 2. Track large binary/data files
git lfs track "fire_archive_SV-C2_817450.csv"
git lfs track "ml_model/*.pkl"
git lfs track "outputs/data/*.db"
git lfs track "webapp/static/videos/*.webm"

# 3. Add Hugging Face Space remote (replace YOUR_USER and YOUR_SPACE)
git remote add hf https://huggingface.co/spaces/YOUR_USER/YOUR_SPACE

# 4. Stage deployment files and force-add LFS-tracked assets ignored by .gitignore
git add Dockerfile .dockerignore requirements.txt .gitattributes webapp/ nosql/ spark_analysis/ outputs/
git add -f fire_archive_SV-C2_817450.csv
git add -f ml_model/gradient_boosting_model.pkl ml_model/random_forest_model.pkl ml_model/decision_tree_model.pkl ml_model/logistic_regression_model.pkl ml_model/frp_regressor_rf.pkl
git add -f outputs/data/fire_nosql_store.db

# 5. Commit and push
git commit -m "Prepare Docker deployment for Hugging Face Spaces"
git push hf main
```

> **Note:** When prompted for a password by Hugging Face, paste a **Hugging Face Access Token** (with `write` permission) from https://huggingface.co/settings/tokens.

### 3. Wait for Build & Open Your Live App
Hugging Face will automatically build `Dockerfile` and expose your app on port `7860` at:
`https://YOUR_USER-YOUR_SPACE.hf.space`

---

## Test the Docker Image Locally (Optional)

If you have Docker Desktop installed:

```powershell
docker build -t nasa-firms-app .
docker run -p 7860:7860 nasa-firms-app
```

Then open http://127.0.0.1:7860.

---

## Deploying Without Live Spark (Lightweight Mode)

If you deploy on a 512 MB host (e.g. Render Free), set the environment variable:
- `ENABLE_SPARK=false`

All other 6 pages (`/`, `/map`, `/simulator`, `/protocols`, `/analytics`, `/models`) will run normally with minimal memory.
