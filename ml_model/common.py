"""
Common Data Loading and Feature Engineering Utilities for ML Models
NASA FIRMS Wildfire Dataset
"""

import os
import sys
import time
import warnings
import numpy as np
import pandas as pd

# Silence joblib loky cpu core warning on Windows
os.environ["LOKY_MAX_CPU_COUNT"] = str(os.cpu_count() or 4)
warnings.filterwarnings('ignore', category=UserWarning, module='joblib')

from sklearn.model_selection import train_test_split
from sklearn.metrics import (
    accuracy_score, precision_score, recall_score, f1_score, roc_auc_score, confusion_matrix
)

if sys.platform.startswith('win'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass

FEATURE_COLS = [
    'latitude', 'longitude', 'brightness', 'bright_t31', 
    'brightness_diff', 'scan', 'track', 'hour', 'month', 
    'is_day', 'confidence_num'
]

def find_dataset():
    """Locate the NASA FIRMS CSV dataset."""
    candidates = [
        "fire_archive_SV-C2_817450.csv",
        os.path.join(os.path.dirname(__file__), "..", "fire_archive_SV-C2_817450.csv"),
        os.path.join(os.path.dirname(__file__), "fire_archive_SV-C2_817450.csv"),
        os.path.expanduser("~/bigdata_project/fire_archive_SV-C2_817450.csv"),
    ]
    for p in candidates:
        if os.path.exists(p):
            return os.path.abspath(p)
    raise FileNotFoundError("Could not locate fire_archive_SV-C2_817450.csv in project workspace.")

def load_and_preprocess_data(sample_size=100000, test_size=0.2, random_state=42):
    """
    Loads dataset, extracts engineered features, and splits into train/test.
    Target: Binary Wildfire Emergency Dispatch Alert (FRP >= 20.0 MW).
    """
    data_path = find_dataset()
    print(f"  [Data] Reading {sample_size:,} records from: {os.path.basename(data_path)}...")
    t0 = time.time()
    
    df = pd.read_csv(data_path, nrows=sample_size)
    df = df.dropna(subset=['latitude', 'longitude', 'brightness', 'bright_t31', 'frp']).copy()
    
    # Feature transformations
    df['brightness_diff'] = df['brightness'] - df['bright_t31']
    df['hour'] = (df['acq_time'] // 100).astype(int)
    df['month'] = pd.to_datetime(df['acq_date']).dt.month
    df['is_day'] = (df['daynight'] == 'D').astype(int)
    
    conf_map = {'l': 0, 'n': 1, 'h': 2}
    df['confidence_num'] = df['confidence'].map(lambda x: conf_map.get(str(x).lower(), 1))
    
    # Operational Target: Wildfire Dispatch Alert (1: FRP >= 20 MW High/Extreme, 0: Routine < 20 MW)
    df['target_dispatch'] = (df['frp'] >= 20.0).astype(int)
    
    X = df[FEATURE_COLS]
    y = df['target_dispatch']
    
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=test_size, random_state=random_state, stratify=y
    )
    
    dt = time.time() - t0
    print(f"  [Data] Prepared {len(X_train):,} train & {len(X_test):,} test samples in {dt:.2f}s")
    print(f"  [Data] Class Distribution: Routine={int((y == 0).sum()):,}, Dispatch Alert={int((y == 1).sum()):,}")
    
    return X_train, X_test, y_train, y_test, FEATURE_COLS

def evaluate_classifier(model_name, model, X_test, y_test, train_time_s):
    """Computes comprehensive classification metrics and verifies accuracy > 90%."""
    t0 = time.time()
    y_pred = model.predict(X_test)
    inference_time_ms = ((time.time() - t0) / len(X_test)) * 1000
    
    acc = accuracy_score(y_test, y_pred)
    prec = precision_score(y_test, y_pred, average='weighted', zero_division=0)
    rec = recall_score(y_test, y_pred, average='weighted', zero_division=0)
    f1 = f1_score(y_test, y_pred, average='weighted', zero_division=0)
    
    # ROC-AUC if predict_proba is available
    roc_auc = None
    if hasattr(model, "predict_proba"):
        try:
            roc_auc = roc_auc_score(y_test, model.predict_proba(X_test)[:, 1])
        except Exception:
            pass
            
    cm = confusion_matrix(y_test, y_pred).tolist()
    
    print("\n" + "=" * 65)
    print(f"  📊 Performance Evaluation: {model_name}")
    print("=" * 65)
    acc_percent = acc * 100
    status_icon = "✅" if acc_percent >= 90.0 else "⚠️"
    print(f"  {status_icon} Accuracy          : {acc_percent:.2f}%  {'[PASSED > 90% REQUIREMENT]' if acc_percent >= 90.0 else '[BELOW 90%]'}")
    print(f"  🎯 Weighted Precision : {prec:.4f}")
    print(f"  🔄 Weighted Recall    : {rec:.4f}")
    print(f"  📈 Weighted F1-Score  : {f1:.4f}")
    if roc_auc is not None:
        print(f"  ✨ ROC-AUC Score      : {roc_auc:.4f}")
    print(f"  ⏱️ Training Duration  : {train_time_s:.2f} seconds")
    print(f"  ⚡ Latency / Sample   : {inference_time_ms:.4f} ms")
    print(f"  🔲 Confusion Matrix   : TN={cm[0][0]}, FP={cm[0][1]}, FN={cm[1][0]}, TP={cm[1][1]}")
    print("=" * 65)
    
    return {
        "model_name": model_name,
        "accuracy": round(float(acc), 4),
        "accuracy_percent": round(float(acc_percent), 2),
        "precision_weighted": round(float(prec), 4),
        "recall_weighted": round(float(rec), 4),
        "f1_weighted": round(float(f1), 4),
        "roc_auc": round(float(roc_auc), 4) if roc_auc is not None else None,
        "training_time_seconds": round(float(train_time_s), 2),
        "inference_latency_per_sample_ms": round(float(inference_time_ms), 4),
        "confusion_matrix": cm,
        "passed_90_percent_target": bool(acc_percent >= 90.0)
    }
