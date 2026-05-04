"""
API Dashboard - FastAPI para visualizar predições em tempo real.

Endpoints:
  GET /              - Health check
  GET /predictions   - Últimas predições (consome do tópico iot-predictions)
  GET /stats         - Estatísticas agregadas
  GET /dashboard     - Página HTML com dashboard em tempo real
"""

import json
import os
import threading
from collections import deque
from datetime import datetime, timezone

from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from kafka import KafkaConsumer

app = FastAPI(title="IoT ML Dashboard", version="1.0.0")

# Buffer circular para armazenar últimas predições
MAX_BUFFER = 500
predictions_buffer: deque = deque(maxlen=MAX_BUFFER)
stats = {
    "total_processed": 0,
    "total_anomalies": 0,
    "start_time": datetime.now(timezone.utc).isoformat(),
    "sensors": {},
}
_lock = threading.Lock()


def kafka_consumer_thread():
    """Thread que consome predições do Kafka em background."""
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.environ.get("KAFKA_OUTPUT_TOPIC", "iot-predictions")

    import time
    max_retries = 60
    for attempt in range(max_retries):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                group_id="dashboard-consumer-group",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                enable_auto_commit=True,
            )
            print(f"Dashboard conectado ao Kafka - tópico: {topic}")
            break
        except Exception as e:
            print(f"Dashboard tentativa {attempt + 1}/{max_retries}: {e}")
            time.sleep(2)
    else:
        print("Dashboard não conseguiu conectar ao Kafka")
        return

    for message in consumer:
        prediction = message.value
        with _lock:
            predictions_buffer.append(prediction)
            stats["total_processed"] += 1
            if prediction.get("is_anomaly"):
                stats["total_anomalies"] += 1

            sensor_id = prediction.get("sensor_id", "unknown")
            if sensor_id not in stats["sensors"]:
                stats["sensors"][sensor_id] = {"count": 0, "anomalies": 0}
            stats["sensors"][sensor_id]["count"] += 1
            if prediction.get("is_anomaly"):
                stats["sensors"][sensor_id]["anomalies"] += 1


@app.on_event("startup")
async def startup_event():
    """Inicia thread do consumer Kafka ao iniciar a API."""
    thread = threading.Thread(target=kafka_consumer_thread, daemon=True)
    thread.start()
    print("Kafka consumer thread iniciada")


@app.get("/")
async def health():
    return {"status": "ok", "service": "iot-ml-dashboard", "timestamp": datetime.now(timezone.utc).isoformat()}


@app.get("/predictions")
async def get_predictions(limit: int = 50, anomalies_only: bool = False):
    """Retorna as últimas predições."""
    with _lock:
        items = list(predictions_buffer)

    if anomalies_only:
        items = [p for p in items if p.get("is_anomaly")]

    return {"predictions": items[-limit:], "count": len(items[-limit:])}


@app.get("/stats")
async def get_stats():
    """Retorna estatísticas agregadas."""
    with _lock:
        anomaly_rate = (
            stats["total_anomalies"] / stats["total_processed"] * 100
            if stats["total_processed"] > 0 else 0
        )
        return {
            **stats,
            "anomaly_rate_percent": round(anomaly_rate, 2),
            "buffer_size": len(predictions_buffer),
        }


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard():
    """Dashboard HTML com atualização em tempo real."""
    return """
    <!DOCTYPE html>
    <html lang="pt-BR">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>IoT ML Dashboard - Detecção de Anomalias</title>
        <style>
            * { margin: 0; padding: 0; box-sizing: border-box; }
            body { font-family: 'Segoe UI', sans-serif; background: #0f0f23; color: #e0e0e0; }
            .header { background: linear-gradient(135deg, #1a1a3e 0%, #0d0d2b 100%);
                       padding: 20px 30px; border-bottom: 2px solid #00d4ff; }
            .header h1 { color: #00d4ff; font-size: 1.5em; }
            .header p { color: #888; font-size: 0.9em; margin-top: 5px; }
            .stats-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
                          gap: 15px; padding: 20px 30px; }
            .stat-card { background: #1a1a3e; border-radius: 10px; padding: 20px;
                         border: 1px solid #2a2a5e; }
            .stat-card .label { color: #888; font-size: 0.8em; text-transform: uppercase; }
            .stat-card .value { font-size: 2em; font-weight: bold; margin-top: 5px; }
            .stat-card .value.normal { color: #00ff88; }
            .stat-card .value.warning { color: #ffaa00; }
            .stat-card .value.danger { color: #ff4444; }
            .predictions { padding: 20px 30px; }
            .predictions h2 { color: #00d4ff; margin-bottom: 15px; }
            table { width: 100%; border-collapse: collapse; }
            th { background: #1a1a3e; color: #00d4ff; padding: 12px; text-align: left;
                 font-size: 0.85em; text-transform: uppercase; }
            td { padding: 10px 12px; border-bottom: 1px solid #1a1a3e; font-size: 0.9em; }
            tr:hover { background: #1a1a3e44; }
            .badge { padding: 3px 10px; border-radius: 12px; font-size: 0.8em; font-weight: bold; }
            .badge.normal { background: #00ff8822; color: #00ff88; }
            .badge.anomaly { background: #ff444422; color: #ff4444; }
            .sensors { padding: 20px 30px; }
            .sensors h2 { color: #00d4ff; margin-bottom: 15px; }
            .sensor-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 10px; }
            .sensor-card { background: #1a1a3e; border-radius: 8px; padding: 15px;
                           border: 1px solid #2a2a5e; }
            .sensor-card .name { color: #00d4ff; font-weight: bold; }
            .sensor-card .info { color: #888; font-size: 0.85em; margin-top: 5px; }
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🏭 IoT ML Dashboard — Detecção de Anomalias em Tempo Real</h1>
            <p>Kafka + Isolation Forest | Atualização a cada 2s</p>
        </div>

        <div class="stats-grid" id="stats-grid"></div>

        <div class="sensors">
            <h2>Sensores</h2>
            <div class="sensor-grid" id="sensor-grid"></div>
        </div>

        <div class="predictions">
            <h2>Últimas Predições</h2>
            <table>
                <thead>
                    <tr>
                        <th>Sensor</th><th>Temp (°C)</th><th>Umidade (%)</th>
                        <th>Pressão (hPa)</th><th>Vibração</th><th>Score</th><th>Status</th>
                        <th>Timestamp</th>
                    </tr>
                </thead>
                <tbody id="predictions-body"></tbody>
            </table>
        </div>

        <script>
            async function updateDashboard() {
                try {
                    const [statsRes, predsRes] = await Promise.all([
                        fetch('/stats'),
                        fetch('/predictions?limit=30')
                    ]);
                    const stats = await statsRes.json();
                    const preds = await predsRes.json();

                    // Stats
                    document.getElementById('stats-grid').innerHTML = `
                        <div class="stat-card">
                            <div class="label">Total Processadas</div>
                            <div class="value normal">${stats.total_processed.toLocaleString()}</div>
                        </div>
                        <div class="stat-card">
                            <div class="label">Anomalias Detectadas</div>
                            <div class="value danger">${stats.total_anomalies.toLocaleString()}</div>
                        </div>
                        <div class="stat-card">
                            <div class="label">Taxa de Anomalia</div>
                            <div class="value ${stats.anomaly_rate_percent > 10 ? 'danger' : 'warning'}">${stats.anomaly_rate_percent}%</div>
                        </div>
                        <div class="stat-card">
                            <div class="label">Buffer</div>
                            <div class="value normal">${stats.buffer_size}</div>
                        </div>
                    `;

                    // Sensors
                    const sensorGrid = document.getElementById('sensor-grid');
                    sensorGrid.innerHTML = Object.entries(stats.sensors || {}).map(([id, s]) => `
                        <div class="sensor-card">
                            <div class="name">${id}</div>
                            <div class="info">Leituras: ${s.count} | Anomalias: ${s.anomalies}</div>
                        </div>
                    `).join('');

                    // Predictions table
                    const tbody = document.getElementById('predictions-body');
                    tbody.innerHTML = preds.predictions.reverse().map(p => `
                        <tr>
                            <td>${p.sensor_id}</td>
                            <td>${p.temperatura}</td>
                            <td>${p.umidade}</td>
                            <td>${p.pressao}</td>
                            <td>${p.vibracao}</td>
                            <td>${p.anomaly_score}</td>
                            <td><span class="badge ${p.is_anomaly ? 'anomaly' : 'normal'}">${p.label}</span></td>
                            <td>${new Date(p.timestamp).toLocaleTimeString()}</td>
                        </tr>
                    `).join('');
                } catch (e) {
                    console.error('Erro ao atualizar dashboard:', e);
                }
            }

            updateDashboard();
            setInterval(updateDashboard, 2000);
        </script>
    </body>
    </html>
    """
