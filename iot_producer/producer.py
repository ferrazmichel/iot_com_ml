"""
Produtor IoT - Simula sensores industriais enviando dados para o Kafka.

Cada mensagem contém: sensor_id, timestamp, temperatura, umidade, pressão, vibração.
Ocasionalmente injeta anomalias para o modelo detectar.
"""

import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


def create_producer(bootstrap_servers: str, max_retries: int = 30) -> KafkaProducer:
    """Cria o producer Kafka com retries para aguardar o broker subir."""
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
            )
            print(f"Conectado ao Kafka em {bootstrap_servers}")
            return producer
        except Exception as e:
            print(f"Tentativa {attempt + 1}/{max_retries} - Kafka não disponível: {e}")
            time.sleep(2)
    raise ConnectionError(f"Não foi possível conectar ao Kafka após {max_retries} tentativas")


def generate_sensor_reading(sensor_id: str, inject_anomaly: bool = False) -> dict:
    """Gera uma leitura de sensor IoT."""
    reading = {
        "sensor_id": sensor_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "temperatura": round(random.gauss(25.0, 3.0), 2),
        "umidade": round(random.gauss(60.0, 10.0), 2),
        "pressao": round(random.gauss(1013.0, 5.0), 2),
        "vibracao": round(abs(random.gauss(0.5, 0.15)), 4),
    }

    if inject_anomaly:
        anomaly_type = random.choice(["temperatura", "vibracao", "pressao", "multiplo"])
        if anomaly_type == "temperatura":
            reading["temperatura"] += random.uniform(15, 35)
        elif anomaly_type == "vibracao":
            reading["vibracao"] += random.uniform(2.0, 4.0)
        elif anomaly_type == "pressao":
            reading["pressao"] += random.choice([-1, 1]) * random.uniform(20, 40)
        else:
            reading["temperatura"] += random.uniform(10, 25)
            reading["vibracao"] += random.uniform(1.5, 3.0)

        reading["temperatura"] = round(reading["temperatura"], 2)
        reading["vibracao"] = round(reading["vibracao"], 4)
        reading["pressao"] = round(reading["pressao"], 2)

    return reading


def main():
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "iot-sensor-data")
    num_sensors = int(os.environ.get("NUM_SENSORS", "5"))
    interval_ms = int(os.environ.get("SEND_INTERVAL_MS", "1000"))
    anomaly_rate = float(os.environ.get("ANOMALY_RATE", "0.08"))

    sensor_ids = [f"sensor-{i:03d}" for i in range(1, num_sensors + 1)]

    producer = create_producer(bootstrap_servers)

    print(f"Iniciando produção de dados IoT...")
    print(f"  Tópico: {topic}")
    print(f"  Sensores: {num_sensors}")
    print(f"  Intervalo: {interval_ms}ms")
    print(f"  Taxa de anomalia: {anomaly_rate * 100}%")

    msg_count = 0
    anomaly_count = 0

    try:
        while True:
            sensor_id = random.choice(sensor_ids)
            is_anomaly = random.random() < anomaly_rate

            reading = generate_sensor_reading(sensor_id, inject_anomaly=is_anomaly)

            producer.send(topic, key=sensor_id, value=reading)
            msg_count += 1

            if is_anomaly:
                anomaly_count += 1

            if msg_count % 50 == 0:
                producer.flush()
                print(f"[Producer] Enviadas: {msg_count} | Anomalias: {anomaly_count} | "
                      f"Último: {sensor_id} temp={reading['temperatura']}°C "
                      f"vib={reading['vibracao']}")

            time.sleep(interval_ms / 1000.0)

    except KeyboardInterrupt:
        print(f"\nProdutor encerrado. Total: {msg_count} mensagens, {anomaly_count} anomalias.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
