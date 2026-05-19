FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PYTHONPATH=/app

# WORKER_ID est injecté par docker compose (entrypoint script)
CMD ["python", "-u", "workers/worker.py"]
