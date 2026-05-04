"""
Treinamento do modelo de ML para detecção de anomalias em dados IoT.

Usa Isolation Forest para detectar leituras anômalas de sensores industriais
(temperatura, umidade, pressão, vibração).
"""

import os
import pickle

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler


def generate_training_data(n_samples: int = 10000) -> pd.DataFrame:
    """Gera dados sintéticos de sensores IoT para treinamento."""
    np.random.seed(42)

    # Dados normais
    normal_data = {
        "temperatura": np.random.normal(loc=25.0, scale=3.0, size=n_samples),
        "umidade": np.random.normal(loc=60.0, scale=10.0, size=n_samples),
        "pressao": np.random.normal(loc=1013.0, scale=5.0, size=n_samples),
        "vibracao": np.random.normal(loc=0.5, scale=0.15, size=n_samples),
    }

    df = pd.DataFrame(normal_data)

    # Injeta ~5% de anomalias
    n_anomalies = int(n_samples * 0.05)
    anomaly_indices = np.random.choice(n_samples, n_anomalies, replace=False)

    df.loc[anomaly_indices, "temperatura"] += np.random.uniform(15, 30, n_anomalies)
    df.loc[anomaly_indices, "vibracao"] += np.random.uniform(1.5, 3.0, n_anomalies)
    df.loc[anomaly_indices, "pressao"] += np.random.uniform(-30, 30, n_anomalies)

    return df


def train_and_save_model(output_dir: str = "/app/model") -> None:
    """Treina o modelo Isolation Forest e salva os artefatos."""
    print("Gerando dados de treinamento...")
    df = generate_training_data()

    print(f"Dataset: {df.shape[0]} amostras, {df.shape[1]} features")
    print(f"Estatísticas:\n{df.describe()}\n")

    # Scaler
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(df)

    # Treina Isolation Forest
    print("Treinando Isolation Forest...")
    model = IsolationForest(
        n_estimators=200,
        contamination=0.05,
        max_samples="auto",
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_scaled)

    # Avalia no próprio treino
    predictions = model.predict(X_scaled)
    n_anomalies = (predictions == -1).sum()
    print(f"Anomalias detectadas no treino: {n_anomalies}/{len(predictions)} "
          f"({100 * n_anomalies / len(predictions):.1f}%)")

    # Salva artefatos
    os.makedirs(output_dir, exist_ok=True)

    model_path = os.path.join(output_dir, "isolation_forest.pkl")
    scaler_path = os.path.join(output_dir, "scaler.pkl")

    with open(model_path, "wb") as f:
        pickle.dump(model, f)
    with open(scaler_path, "wb") as f:
        pickle.dump(scaler, f)

    print(f"Modelo salvo em: {model_path}")
    print(f"Scaler salvo em: {scaler_path}")


if __name__ == "__main__":
    output = os.environ.get("MODEL_OUTPUT_DIR", "/app/model")
    train_and_save_model(output)
