"""
Model 2: Optimized CART Decision Tree Classifier
NASA FIRMS Wildfire Dispatch Alert Classification
Target Accuracy Requirement: > 90%
"""

import os
import sys
import time
import joblib
from sklearn.tree import DecisionTreeClassifier

# Import common project loader
sys.path.insert(0, os.path.dirname(__file__))
from common import load_and_preprocess_data, evaluate_classifier

MODEL_PATH = os.path.join(os.path.dirname(__file__), "decision_tree_model.pkl")

def train_decision_tree(sample_size=100000):
    print("=" * 65)
    print("🌲 [Model 2/4] Training Optimized Decision Tree Classifier (CART)")
    print("   Target: NASA Wildfire Emergency Dispatch Alert (FRP >= 20 MW)")
    print("=" * 65)

    X_train, X_test, y_train, y_test, feature_names = load_and_preprocess_data(sample_size=sample_size)

    print("\n  [Training] Fitting DecisionTreeClassifier (max_depth=8, min_samples_leaf=10)...")
    t0 = time.time()
    
    dt = DecisionTreeClassifier(
        criterion="gini",
        max_depth=8,
        min_samples_split=20,
        min_samples_leaf=10,
        random_state=42
    )
    dt.fit(X_train, y_train)
    train_time = time.time() - t0

    # Evaluate Model Performance
    metrics = evaluate_classifier("Decision Tree", dt, X_test, y_test, train_time)

    # Display Top Decision Features
    importances = dt.feature_importances_
    top_indices = importances.argsort()[::-1][:4]
    print("\n  🔑 Top Decision Splitting Features:")
    for idx in top_indices:
        print(f"     • {feature_names[idx]:<16}: {importances[idx]:.4f}")

    # Persist Trained Model Artifact
    joblib.dump(dt, MODEL_PATH)
    print(f"\n  💾 Model artifact successfully saved to: {os.path.basename(MODEL_PATH)}")
    
    return dt, metrics

if __name__ == "__main__":
    train_decision_tree()
