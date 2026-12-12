# Free Deployment Guide — Render.com (Zero Docker, Free Tier)

This project is pre-configured for **100% free, zero-Docker deployment on Render.com** directly from GitHub (`render.yaml` + `requirements-render.txt`).

## 1. Deploy on Render.com (3 Minutes, No Docker)
1. Go to https://render.com and sign in with **GitHub**.
2. Click **New +** → **Web Service** (or **Blueprint** to auto-read `render.yaml`).
3. Select your repository: **`kanishka1259/FireWatch-BigDataAnalytics`**.
4. Confirm these settings (auto-filled if using Blueprint):
   - **Runtime**: `Python 3`
   - **Branch**: `main`
   - **Build Command**: `pip install -r requirements-render.txt`
   - **Start Command**: `gunicorn -w 1 --threads 4 --timeout 120 --bind 0.0.0.0:$PORT webapp.app:app`
   - **Instance Type**: **Free**
   - **Environment Variables**:
     - `ENABLE_SPARK` = `false`
     - `PYTHON_VERSION` = `3.11.11`
5. Click **Create Web Service**.
6. Wait ~2 minutes for the build to finish — your live URL will be `https://<your-service-name>.onrender.com`.

### What Works on Render Free
- **Overview Hub** (`/`)
- **Global Fire Map** (`/map`) — 1,200+ hotspots from SQLite JSONB store
- **WARD Dispatch Simulator** (`/simulator`) — live inference across all 4 ML classifiers + FRP regressor
- **WARD Protocols** (`/protocols`)
- **Analytics & 300-DPI Gallery** (`/analytics`)
- **ML Models Scorecard** (`/models`) — scikit-learn & PySpark 4-model results + charts
- **Spark SQL Studio** (`/spark`) — shows offline notice in lightweight cloud mode (run locally with `python webapp\app.py` for live PySpark SQL)

---

## 2. Run Locally (With Full Live PySpark)
```powershell
cd d:\bigdata_project
python webapp\app.py
```
Open http://127.0.0.1:5000 (and Spark Web UI at http://localhost:4040).
