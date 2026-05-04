FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer.py .

ENV MODEL_DIR=/app/model

CMD ["python", "-u", "consumer.py"]
