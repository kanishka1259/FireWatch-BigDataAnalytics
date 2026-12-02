"""
Model 4: Histogram Gradient Boosted Decision Trees (GBDT)
NASA FIRMS Wildfire Dispatch Alert Classification
Target Accuracy Requirement: > 90%
"""

import os
import sys

# Silence loky core counting warning on Windows
os.environ["LOKY_MAX_CPU_COUNT"] = str(os.cpu_count() or 4)

import time
import joblib
from sklearn.ensemble import HistGradientBoostingClassifier

# Import common project loader
sys.path.insert(0, os.path.dirname(__file__))
from common import load_and_preprocess_data, evaluate_classifier

MODEL_PATH = os.path.join(os.path.dirname(__file__), "gradient_boosting_model.pkl")

def train_gradient_boosting(sample_size=100000):
    print("=" * 65)
    print("⚡ [Model 4/4] Training Histogram Gradient Boosted Trees (GBDT)")
    print("   Target: NASA Wildfire Emergency Dispatch Alert (FRP >= 20 MW)")
    print("=" * 65)

    X_train, X_test, y_train, y_test, _ = load_and_preprocess_data(sample_size=sample_size)

    print("\n  [Training] Fitting HistGradientBoostingClassifier (max_iter=100, max_depth=8)...")
    t0 = time.time()
    
    hgb = HistGradientBoostingClassifier(
        max_iter=100,
        max_depth=8,
        learning_rate=0.1,
        min_samples_leaf=20,
        random_state=42
    )
    hgb.fit(X_train, y_train)
    train_time = time.time() - t0

    # Evaluate Model Performance
    metrics = evaluate_classifier("Gradient Boosted Trees", hgb, X_test, y_test, train_time)

    # Persist Trained Model Artifact
    joblib.dump(hgb, MODEL_PATH)
    print(f"  💾 Model artifact successfully saved to: {os.path.basename(MODEL_PATH)}")
    
    return hgb, metrics

if __name__ == "__main__":
    train_gradient_boosting()
