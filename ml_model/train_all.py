"""
Master Orchestration Script: Trains all 4 ML Models sequentially
Validates that each model exceeds the >90% accuracy benchmark.
NASA FIRMS Wildfire Dispatch Alert Classification
"""

import os
import sys

# Silence loky core counting warning on Windows
os.environ["LOKY_MAX_CPU_COUNT"] = str(os.cpu_count() or 4)

import time
import json
import pandas as pd

sys.path.insert(0, os.path.dirname(__file__))
from common import load_and_preprocess_data, evaluate_classifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import LogisticRegression
from sklearn.tree import DecisionTreeClassifier
from sklearn.ensemble import RandomForestClassifier, HistGradientBoostingClassifier
import joblib

MODEL_DIR = os.path.dirname(__file__)
OUTPUT_DIR = os.path.join(MODEL_DIR, "..", "outputs", "data")
os.makedirs(OUTPUT_DIR, exist_ok=True)

def train_all_models(sample_size=100000):
    print("=" * 70)
    print("🤖 NASA FIRMS Wildfire Machine Learning Training Pipeline")
    print("   Goal: Train 4 Distinct Classifiers & Validate Accuracy > 90%")
    print("   Target: High/Extreme Dispatch Alert Classification (FRP >= 20 MW)")
    print("=" * 70)
    
    # Load dataset once for consistent benchmarking
    X_train, X_test, y_train, y_test, feature_names = load_and_preprocess_data(sample_size=sample_size)
    
    models = [
        (
            "Logistic Regression",
            make_pipeline(StandardScaler(), LogisticRegression(C=1.0, max_iter=500, random_state=42)),
            "logistic_regression_model.pkl"
        ),
        (
            "Decision Tree",
            DecisionTreeClassifier(max_depth=8, min_samples_leaf=10, random_state=42),
            "decision_tree_model.pkl"
        ),
        (
            "Random Forest",
            RandomForestClassifier(n_estimators=100, max_depth=14, min_samples_leaf=5, random_state=42, n_jobs=-1),
            "random_forest_model.pkl"
        ),
        (
            "Gradient Boosted Trees",
            HistGradientBoostingClassifier(max_iter=100, max_depth=8, learning_rate=0.1, random_state=42),
            "gradient_boosting_model.pkl"
        ),
    ]
    
    results = []
    
    for idx, (name, model, pkl_name) in enumerate(models, 1):
        print(f"\n[{idx}/4] Training {name}...")
        t0 = time.time()
        model.fit(X_train, y_train)
        duration = time.time() - t0
        
        # Evaluate
        res = evaluate_classifier(name, model, X_test, y_test, duration)
        
        # Save model artifact
        save_path = os.path.join(MODEL_DIR, pkl_name)
        joblib.dump(model, save_path)
        print(f"  💾 Saved {name} to {pkl_name}")
        
        results.append(res)
        
    # Summary Table
    print("\n" + "=" * 80)
    print(f"{'Model Name':<26} | {'Accuracy':<10} | {'Weighted F1':<12} | {'ROC-AUC':<9} | {'Status (>90%)':<14}")
    print("-" * 80)
    for r in results:
        status = "PASSED (>=90%)" if r["accuracy_percent"] >= 90.0 else "FAILED (<90%)"
        auc_str = f"{r['roc_auc']:.4f}" if r["roc_auc"] is not None else "N/A"
        print(f"{r['model_name']:<26} | {r['accuracy_percent']:>7.2f}%  | {r['f1_weighted']:>11.4f}  | {auc_str:>8}  | ✅ {status:<12}")
    print("=" * 80)
    
    # Save JSON summary report
    report_file = os.path.join(OUTPUT_DIR, "four_models_comparison.json")
    with open(report_file, "w") as f:
        json.dump({
            "task": "Wildfire Emergency Dispatch Alert Classification (FRP >= 20 MW)",
            "sample_records": sample_size,
            "train_records": len(X_train),
            "test_records": len(X_test),
            "all_models_exceeded_90_percent": all(r["accuracy_percent"] >= 90.0 for r in results),
            "models": results
        }, f, indent=2)
    print(f"\n📊 Summary benchmark report saved to: outputs/data/four_models_comparison.json")

if __name__ == "__main__":
    train_all_models()
