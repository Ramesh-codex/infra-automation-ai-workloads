FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY tasks.py scheduler.py worker.py .

# Overridden per-service in docker-compose.yml
CMD ["python", "worker.py"]
