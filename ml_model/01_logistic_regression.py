"""
Model 1: Regularized Logistic Regression Classifier (Standardized)
NASA FIRMS Wildfire Dispatch Alert Classification
Target Accuracy Requirement: > 90%
"""

import os
import sys

# Silence loky core counting warning on Windows
os.environ["LOKY_MAX_CPU_COUNT"] = str(os.cpu_count() or 4)

import time
import joblib
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.linear_model import LogisticRegression

# Import common project loader
sys.path.insert(0, os.path.dirname(__file__))
from common import load_and_preprocess_data, evaluate_classifier

MODEL_PATH = os.path.join(os.path.dirname(__file__), "logistic_regression_model.pkl")

def train_logistic_regression(sample_size=100000):
    print("=" * 65)
    print("🚀 [Model 1/4] Training Regularized Logistic Regression Classifier")
    print("   Target: NASA Wildfire Emergency Dispatch Alert (FRP >= 20 MW)")
    print("=" * 65)

    X_train, X_test, y_train, y_test, _ = load_and_preprocess_data(sample_size=sample_size)

    print("\n  [Training] Fitting StandardScaler + LogisticRegression Pipeline...")
    t0 = time.time()
    
    # Standardized Logistic Regression with L2 Regularization
    pipeline = make_pipeline(
        StandardScaler(),
        LogisticRegression(C=1.0, max_iter=500, solver="lbfgs", random_state=42)
    )
    pipeline.fit(X_train, y_train)
    train_time = time.time() - t0

    # Evaluate Model Performance
    metrics = evaluate_classifier("Logistic Regression", pipeline, X_test, y_test, train_time)

    # Persist Trained Model Artifact
    joblib.dump(pipeline, MODEL_PATH)
    print(f"  💾 Model artifact successfully saved to: {os.path.basename(MODEL_PATH)}")
    
    return pipeline, metrics

if __name__ == "__main__":
    train_logistic_regression()
