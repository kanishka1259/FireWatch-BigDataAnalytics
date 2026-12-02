"""
Model 3: Distributed Ensemble Random Forest Classifier
NASA FIRMS Wildfire Dispatch Alert Classification
Target Accuracy Requirement: > 90%
"""

import os
import sys

# Silence loky core counting warning on Windows
os.environ["LOKY_MAX_CPU_COUNT"] = str(os.cpu_count() or 4)

import time
import joblib
from sklearn.ensemble import RandomForestClassifier

# Import common project loader
sys.path.insert(0, os.path.dirname(__file__))
from common import load_and_preprocess_data, evaluate_classifier

MODEL_PATH = os.path.join(os.path.dirname(__file__), "random_forest_model.pkl")

def train_random_forest(sample_size=100000):
    print("=" * 65)
    print("🌲🌲 [Model 3/4] Training Ensemble Random Forest Classifier")
    print("   Target: NASA Wildfire Emergency Dispatch Alert (FRP >= 20 MW)")
    print("=" * 65)

    X_train, X_test, y_train, y_test, feature_names = load_and_preprocess_data(sample_size=sample_size)

    print("\n  [Training] Fitting RandomForestClassifier (100 trees, max_depth=14)...")
    t0 = time.time()
    
    rf = RandomForestClassifier(
        n_estimators=100,
        max_depth=14,
        min_samples_leaf=5,
        max_features="sqrt",
        random_state=42,
        n_jobs=-1
    )
    rf.fit(X_train, y_train)
    train_time = time.time() - t0

    # Evaluate Model Performance
    metrics = evaluate_classifier("Random Forest", rf, X_test, y_test, train_time)

    # Display Feature Importance
    importances = rf.feature_importances_
    sorted_idx = importances.argsort()[::-1][:5]
    print("\n  🔑 Top 5 Gini Importance Features:")
    for idx in sorted_idx:
        print(f"     • {feature_names[idx]:<16}: {importances[idx]:.4f}")

    # Persist Trained Model Artifact
    joblib.dump(rf, MODEL_PATH)
    print(f"\n  💾 Model artifact successfully saved to: {os.path.basename(MODEL_PATH)}")
    
    return rf, metrics

if __name__ == "__main__":
    train_random_forest()
