FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY train_model.py .

# Diretório onde o modelo será salvo (volume compartilhado)
ENV MODEL_OUTPUT_DIR=/app/model
RUN mkdir -p /app/model

CMD ["python", "train_model.py"]
