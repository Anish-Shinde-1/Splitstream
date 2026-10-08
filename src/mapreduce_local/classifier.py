#!/usr/bin/env python3
"""
classifier.py
Decision Engine Machine Learning Pipeline for SplitStream.

Trains lightweight Random Forest models on empirical video transcode datasets:
1. Processing Mode Classifier (monolithic_direct vs micro_chunk_scatter)
2. Optimal Chunk Duration Classifier (2s vs 5s vs 10s)
3. Compute Workload Intensity Regressor (compute_score: 1.0 - 10.0)

Exports serialized model bundle to models/decision_engine.joblib.
Provides evaluate_video(metadata, user_tier) for pipeline inference.
"""

import os
import sys
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, classification_report, mean_squared_error, r2_score

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DATASET_PATH = os.path.join(CURRENT_DIR, "data", "video_transcode_dataset.csv")
DEFAULT_MODEL_PATH = os.path.join(CURRENT_DIR, "models", "decision_engine.joblib")

FEATURE_NUMERIC = [
    "duration_sec",
    "width",
    "height",
    "pixel_count",
    "fps",
    "bitrate_kbps",
    "file_size_mb",
    "bits_per_pixel_frame",
]
CODEC_MAP = {"h264": 0, "hevc": 1, "vp9": 2, "av1": 3}


class DecisionEngine:
    """Intelligent Workload & Routing Decision Engine for SplitStream."""

    def __init__(self, model_bundle_path=DEFAULT_MODEL_PATH):
        self.model_bundle_path = model_bundle_path
        self.bundle = None
        if os.path.exists(model_bundle_path):
            self.load()

    def _prepare_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """Prepares numerical and encoded categorical features."""
        df_feat = df[FEATURE_NUMERIC].copy()
        codec_codes = df["codec"].map(lambda c: CODEC_MAP.get(str(c).lower(), 0))
        df_feat["codec_code"] = codec_codes
        return df_feat

    def train_and_save(self, dataset_path=DEFAULT_DATASET_PATH, out_path=DEFAULT_MODEL_PATH):
        """Trains Random Forest models and saves the bundle."""
        if not os.path.exists(dataset_path):
            raise FileNotFoundError(f"Dataset not found at: {dataset_path}")

        print(f"[*] Loading training dataset from: {dataset_path}")
        df = pd.read_csv(dataset_path)
        X = self._prepare_features(df)

        y_mode = (df["processing_mode"] == "micro_chunk_scatter").astype(int)
        y_chunk = df["optimal_chunk_sec"].astype(int)
        y_score = df["compute_score"].astype(float)

        X_train, X_test, y_m_tr, y_m_te, y_c_tr, y_c_te, y_s_tr, y_s_te = train_test_split(
            X, y_mode, y_chunk, y_score, test_size=0.20, random_state=42
        )

        print("[*] Training Processing Mode Classifier (Monolithic vs Scatter)...")
        clf_mode = RandomForestClassifier(n_estimators=100, max_depth=8, random_state=42)
        clf_mode.fit(X_train, y_m_tr)
        mode_preds = clf_mode.predict(X_test)
        mode_acc = accuracy_score(y_m_te, mode_preds)
        print(f"    Mode Accuracy: {mode_acc * 100:.2f}%")

        print("[*] Training Optimal Chunk Duration Classifier (2s vs 5s vs 10s)...")
        clf_chunk = RandomForestClassifier(n_estimators=100, max_depth=10, random_state=42)
        clf_chunk.fit(X_train, y_c_tr)
        chunk_preds = clf_chunk.predict(X_test)
        chunk_acc = accuracy_score(y_c_te, chunk_preds)
        print(f"    Chunk Accuracy: {chunk_acc * 100:.2f}%")
        print("\nClassification Report (Optimal Chunk Duration):")
        print(classification_report(y_c_te, chunk_preds, target_names=["2s", "5s", "10s"]))

        print("[*] Training Compute Workload Regressor (1.0 - 10.0)...")
        reg_score = RandomForestRegressor(n_estimators=100, max_depth=10, random_state=42)
        reg_score.fit(X_train, y_s_tr)
        score_preds = reg_score.predict(X_test)
        rmse = np.sqrt(mean_squared_error(y_s_te, score_preds))
        r2 = r2_score(y_s_te, score_preds)
        print(f"    Compute Score RMSE: {rmse:.3f}, R^2: {r2:.4f}")

        bundle = {
            "clf_mode": clf_mode,
            "clf_chunk": clf_chunk,
            "reg_score": reg_score,
            "feature_cols": list(X.columns),
            "codec_map": CODEC_MAP,
            "metrics": {
                "mode_accuracy": mode_acc,
                "chunk_accuracy": chunk_acc,
                "score_rmse": rmse,
                "score_r2": r2,
            },
        }

        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        joblib.dump(bundle, out_path)
        self.bundle = bundle
        print(f"\n[OK] Trained Decision Engine bundle successfully saved to: {out_path}")
        return bundle

    def load(self, model_bundle_path=None):
        """Loads serialized model bundle."""
        path = model_bundle_path or self.model_bundle_path
        if not os.path.exists(path):
            raise FileNotFoundError(f"Model bundle not found at {path}")
        self.bundle = joblib.load(path)
        self.model_bundle_path = path

    def evaluate_video(self, metadata: dict, user_tier: str = "free") -> dict:
        """
        Infers execution parameters given video metadata and user SLA tier.
        
        Args:
            metadata: Output dictionary from extractor.py.
            user_tier: 'free' or 'premium'.
            
        Returns:
            Dictionary with processing_mode, recommended_chunk_sec, compute_score,
            target_queue, and confidence/metadata info.
        """
        if self.bundle is None:
            if os.path.exists(self.model_bundle_path):
                self.load()
            else:
                raise RuntimeError("Decision engine models have not been trained or loaded.")

        # Ensure all required fields exist or compute fallbacks
        duration = float(metadata.get("duration", 10.0))
        w = int(metadata.get("width", 1920))
        h = int(metadata.get("height", 1080))
        pixel_count = int(metadata.get("pixel_count", w * h))
        fps = float(metadata.get("fps", 30.0))
        bitrate_kbps = float(metadata.get("bitrate_kbps", 4000.0))
        file_size_mb = float(metadata.get("file_size_mb", 10.0))
        bppf = float(metadata.get("bits_per_pixel_frame", 0.08))
        codec = str(metadata.get("codec", "h264")).lower()

        codec_code = CODEC_MAP.get(codec, 0)

        # Assemble feature row matching training columns exactly
        row = {
            "duration_sec": duration,
            "width": w,
            "height": h,
            "pixel_count": pixel_count,
            "fps": fps,
            "bitrate_kbps": bitrate_kbps,
            "file_size_mb": file_size_mb,
            "bits_per_pixel_frame": bppf,
            "codec_code": codec_code,
        }
        df_row = pd.DataFrame([row])

        # Run inferences
        mode_prob = self.bundle["clf_mode"].predict_proba(df_row)[0]
        # class 1 is micro_chunk_scatter
        is_scatter = self.bundle["clf_mode"].predict(df_row)[0] == 1
        processing_mode = "micro_chunk_scatter" if is_scatter else "monolithic_direct"

        recommended_chunk_sec = int(self.bundle["clf_chunk"].predict(df_row)[0])
        compute_score = round(float(self.bundle["reg_score"].predict(df_row)[0]), 2)

        # Queue routing based on SLA tier
        tier = user_tier.lower()
        if tier == "premium":
            target_queue = "premium_queue"
            routing_key = "transcode.premium"
        else:
            target_queue = "free_queue"
            routing_key = "transcode.free"

        return {
            "processing_mode": processing_mode,
            "recommended_chunk_sec": recommended_chunk_sec,
            "compute_score": compute_score,
            "target_queue": target_queue,
            "routing_key": routing_key,
            "user_tier": tier,
            "estimated_chunks": max(1, int(np.ceil(duration / recommended_chunk_sec))),
            "mode_confidence": round(float(max(mode_prob)), 3),
        }


if __name__ == "__main__":
    engine = DecisionEngine()
    print("==================================================")
    print("   SPLITSTREAM PHASE 1 DECISION ENGINE TRAINING   ")
    print("==================================================")
    engine.train_and_save()

    print("\n[*] Validating Inference against Sample Metadata Profiles:")
    print("--------------------------------------------------")
    # Test 1: 4K 60fps Heavy Clip (like our test input.mp4)
    sample_4k = {
        "duration": 82.52,
        "width": 3840,
        "height": 2160,
        "pixel_count": 8294400,
        "fps": 24.0,
        "bitrate_kbps": 15703.5,
        "file_size_mb": 154.47,
        "codec": "h264",
        "bits_per_pixel_frame": 0.0789,
    }
    decision_4k = engine.evaluate_video(sample_4k, user_tier="premium")
    print("\n1. 4K 82s Video (input.mp4 sample profile):")
    for k, v in decision_4k.items():
        print(f"   - {k:22}: {v}")

    # Test 2: Short 10s 720p Talking Head (Monolithic bypass candidate)
    sample_short = {
        "duration": 12.0,
        "width": 1280,
        "height": 720,
        "pixel_count": 921600,
        "fps": 30.0,
        "bitrate_kbps": 2200.0,
        "file_size_mb": 3.15,
        "codec": "h264",
        "bits_per_pixel_frame": 0.079,
    }
    decision_short = engine.evaluate_video(sample_short, user_tier="free")
    print("\n2. Short 12s 720p Video (Bypass Candidate):")
    for k, v in decision_short.items():
        print(f"   - {k:22}: {v}")
