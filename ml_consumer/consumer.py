"""
Consumidor ML - Consome dados do Kafka e faz predições em tempo real.

Carrega o modelo Isolation Forest treinado e classifica cada leitura
como normal ou anômala. Publica resultados no tópico 'iot-predictions'.
"""

import json
import os
import pickle
import time
from datetime import datetime, timezone

import numpy as np
from kafka import KafkaConsumer, KafkaProducer


def load_model(model_dir: str = "/app/model"):
    """Carrega o modelo e o scaler salvos."""
    model_path = os.path.join(model_dir, "isolation_forest.pkl")
    scaler_path = os.path.join(model_dir, "scaler.pkl")

    # Espera os arquivos existirem (o trainer pode ainda estar rodando)
    max_wait = 120
    waited = 0
    while not (os.path.exists(model_path) and os.path.exists(scaler_path)):
        print(f"Aguardando modelo em {model_dir}... ({waited}s)")
        time.sleep(5)
        waited += 5
        if waited >= max_wait:
            raise FileNotFoundError(f"Modelo não encontrado em {model_dir} após {max_wait}s")

    with open(model_path, "rb") as f:
        model = pickle.load(f)
    with open(scaler_path, "rb") as f:
        scaler = pickle.load(f)

    print(f"Modelo carregado de {model_dir}")
    return model, scaler


def create_consumer(bootstrap_servers: str, topic: str, group_id: str,
                    max_retries: int = 30) -> KafkaConsumer:
    """Cria consumer Kafka com retries."""
    for attempt in range(max_retries):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=True,
                max_poll_interval_ms=300000,
            )
            print(f"Consumer conectado ao Kafka - tópico: {topic}")
            return consumer
        except Exception as e:
            print(f"Tentativa {attempt + 1}/{max_retries} - Kafka não disponível: {e}")
            time.sleep(2)
    raise ConnectionError("Não foi possível conectar ao Kafka")


def create_producer(bootstrap_servers: str, max_retries: int = 30) -> KafkaProducer:
    """Cria producer Kafka para publicar predições."""
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
            )
            return producer
        except Exception as e:
            print(f"Tentativa producer {attempt + 1}/{max_retries}: {e}")
            time.sleep(2)
    raise ConnectionError("Não foi possível criar producer Kafka")


def predict(model, scaler, reading: dict) -> dict:
    """Faz predição para uma leitura de sensor."""
    features = np.array([[
        reading["temperatura"],
        reading["umidade"],
        reading["pressao"],
        reading["vibracao"],
    ]])

    features_scaled = scaler.transform(features)
    prediction = model.predict(features_scaled)[0]
    anomaly_score = model.decision_function(features_scaled)[0]

    is_anomaly = bool(prediction == -1)

    return {
        "sensor_id": reading["sensor_id"],
        "timestamp": reading["timestamp"],
        "prediction_timestamp": datetime.now(timezone.utc).isoformat(),
        "temperatura": reading["temperatura"],
        "umidade": reading["umidade"],
        "pressao": reading["pressao"],
        "vibracao": reading["vibracao"],
        "is_anomaly": is_anomaly,
        "anomaly_score": round(float(anomaly_score), 6),
        "label": "ANOMALIA" if is_anomaly else "NORMAL",
    }


def main():
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    input_topic = os.environ.get("KAFKA_TOPIC", "iot-sensor-data")
    output_topic = os.environ.get("KAFKA_OUTPUT_TOPIC", "iot-predictions")
    group_id = os.environ.get("KAFKA_GROUP_ID", "ml-consumer-group")
    model_dir = os.environ.get("MODEL_DIR", "/app/model")

    # Carrega modelo
    model, scaler = load_model(model_dir)

    # Conecta ao Kafka
    consumer = create_consumer(bootstrap_servers, input_topic, group_id)
    producer = create_producer(bootstrap_servers)

    print(f"Iniciando predições em tempo real...")
    print(f"  Input: {input_topic} -> Output: {output_topic}")

    msg_count = 0
    anomaly_count = 0

    try:
        for message in consumer:
            reading = message.value

            result = predict(model, scaler, reading)

            producer.send(output_topic, key=reading["sensor_id"], value=result)

            msg_count += 1
            if result["is_anomaly"]:
                anomaly_count += 1
                print(f"🚨 ANOMALIA | {result['sensor_id']} | "
                      f"temp={result['temperatura']}°C vib={result['vibracao']} "
                      f"score={result['anomaly_score']}")

            if msg_count % 50 == 0:
                producer.flush()
                print(f"[ML Consumer] Processadas: {msg_count} | "
                      f"Anomalias: {anomaly_count} "
                      f"({100 * anomaly_count / msg_count:.1f}%)")

    except KeyboardInterrupt:
        print(f"\nConsumer encerrado. Total: {msg_count}, Anomalias: {anomaly_count}")
    finally:
        consumer.close()
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
