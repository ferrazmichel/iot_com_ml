# 🏭 IoT ML com Kafka — Detecção de Anomalias em Tempo Real

Projeto prático que integra **Apache Kafka**, **Machine Learning (Isolation Forest)**, **Docker** e **Kubernetes** para detectar anomalias em dados de sensores IoT industriais em tempo real.

## Arquitetura

```
┌──────────────┐     ┌─────────┐     ┌──────────────┐     ┌─────────┐     ┌───────────────┐
│ IoT Producer │────>│  Kafka  │────>│ ML Consumer  │────>│  Kafka  │────>│ API Dashboard │
│ (sensores)   │     │ topic:  │     │ (predições)  │     │ topic:  │     │ (FastAPI)     │
│              │     │iot-data │     │              │     │iot-pred │     │ :8000         │
└──────────────┘     └─────────┘     └──────────────┘     └─────────┘     └───────────────┘
                                            │
                                     ┌──────┴──────┐
                                     │  ML Trainer  │
                                     │ (Isolation   │
                                     │  Forest)     │
                                     └─────────────┘
```

## Componentes

| Serviço | Descrição | Tecnologia |
|---------|-----------|------------|
| **ml-trainer** | Treina modelo Isolation Forest com dados sintéticos | scikit-learn |
| **iot-producer** | Simula 5 sensores IoT (temp, umidade, pressão, vibração) | kafka-python |
| **ml-consumer** | Consome dados, faz predição em tempo real, publica resultado | kafka-python + sklearn |
| **api-dashboard** | API REST + Dashboard web com atualização a cada 2s | FastAPI |
| **kafka** | Message broker central | Confluent Kafka 7.6 |
| **kafka-ui** | Interface web para visualizar tópicos e mensagens | Provectus Kafka UI |

## Pré-requisitos

- **Docker** e **Docker Compose** (v2+)
- **Kubernetes** (opcional): `minikube`, `kind` ou Docker Desktop com K8s habilitado

## Início Rápido com Docker Compose

```bash
# 1. Clonar/entrar na pasta do projeto
cd ml_com_kafka

# 2. Subir todos os serviços
docker compose up --build

# 3. Acessar:
#    Dashboard:  http://localhost:8000/dashboard
#    API Stats:  http://localhost:8000/stats
#    API Preds:  http://localhost:8000/predictions
#    Kafka UI:   http://localhost:8080
```

### O que acontece:

1. **Zookeeper** e **Kafka** sobem primeiro (com healthchecks)
2. **ML Trainer** treina o modelo Isolation Forest e salva em volume compartilhado
3. **IoT Producer** começa a enviar leituras de sensores para o tópico `iot-sensor-data`
4. **ML Consumer** consome cada mensagem, aplica o modelo e publica em `iot-predictions`
5. **API Dashboard** exibe tudo em tempo real no browser

### Comandos úteis:

```bash
# Ver logs de um serviço específico
docker compose logs -f ml-consumer

# Ver logs do producer
docker compose logs -f iot-producer

# Parar tudo
docker compose down

# Parar e remover volumes (limpa o modelo treinado)
docker compose down -v

# Rebuild após alterar código
docker compose up --build -d
```

## Deploy com Kubernetes (Minikube)

```bash
# 1. Iniciar minikube
minikube start --memory=4096 --cpus=2

# 2. Usar Docker do minikube para build das imagens
eval $(minikube docker-env)

# 3. Buildar as imagens
docker build -t iot-ml/ml-trainer:latest ./ml_trainer
docker build -t iot-ml/iot-producer:latest ./iot_producer
docker build -t iot-ml/ml-consumer:latest ./ml_consumer
docker build -t iot-ml/api-dashboard:latest ./api_dashboard

# 4. Aplicar os manifests na ordem
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/kafka.yaml
kubectl apply -f k8s/ml-trainer.yaml

# 5. Esperar o trainer completar
kubectl wait --for=condition=complete job/ml-trainer -n iot-ml --timeout=120s

# 6. Deploy dos apps
kubectl apply -f k8s/apps.yaml
kubectl apply -f k8s/dashboard.yaml

# 7. Acessar o dashboard
minikube service api-dashboard -n iot-ml
```

### Comandos K8s úteis:

```bash
# Ver todos os recursos no namespace
kubectl get all -n iot-ml

# Ver logs do consumer ML
kubectl logs -f deployment/ml-consumer -n iot-ml

# Ver logs do producer
kubectl logs -f deployment/iot-producer -n iot-ml

# Escalar o consumer (mais instâncias processando)
kubectl scale deployment/ml-consumer --replicas=3 -n iot-ml

# Ver status do Job do trainer
kubectl describe job/ml-trainer -n iot-ml

# Limpar tudo
kubectl delete namespace iot-ml
```

## Estrutura do Projeto

```
ml_com_kafka/
├── docker-compose.yml          # Orquestração Docker completa
├── ml_trainer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── train_model.py          # Treina Isolation Forest
├── iot_producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py             # Simula sensores IoT -> Kafka
├── ml_consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py             # Kafka -> ML predict -> Kafka
├── api_dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py                  # FastAPI + Dashboard HTML
└── k8s/
    ├── namespace.yaml
    ├── kafka.yaml              # Zookeeper + Kafka StatefulSets
    ├── ml-trainer.yaml         # Job + PVC para modelo
    ├── apps.yaml               # Producer + Consumer Deployments
    └── dashboard.yaml          # Dashboard Deployment + Service
```

## Endpoints da API

| Método | Endpoint | Descrição |
|--------|----------|-----------|
| GET | `/` | Health check |
| GET | `/predictions?limit=50` | Últimas N predições |
| GET | `/predictions?anomalies_only=true` | Apenas anomalias |
| GET | `/stats` | Estatísticas agregadas |
| GET | `/dashboard` | Dashboard web em tempo real |

## Conceitos que você vai aprender

- **Apache Kafka**: producers, consumers, tópicos, consumer groups, serialização
- **Machine Learning**: Isolation Forest, detecção de anomalias, StandardScaler, serialização de modelos
- **Docker**: multi-container, volumes compartilhados, healthchecks, build multi-stage
- **Kubernetes**: Namespaces, StatefulSets, Deployments, Jobs, Services, PVCs, probes
- **FastAPI**: API REST, endpoints async, respostas HTML
- **Arquitetura Event-Driven**: desacoplamento via mensageria, processamento em tempo real

## Variáveis de Ambiente

| Variável | Default | Descrição |
|----------|---------|-----------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Endereço do broker Kafka |
| `KAFKA_TOPIC` | `iot-sensor-data` | Tópico de entrada (dados brutos) |
| `KAFKA_OUTPUT_TOPIC` | `iot-predictions` | Tópico de saída (predições) |
| `NUM_SENSORS` | `5` | Quantidade de sensores simulados |
| `SEND_INTERVAL_MS` | `500` | Intervalo entre mensagens (ms) |
| `ANOMALY_RATE` | `0.08` | % de anomalias injetadas (0-1) |
| `MODEL_DIR` | `/app/model` | Diretório do modelo treinado |
