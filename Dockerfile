# Image for the Python services (simulator, feed gateway, stream processor, API,
# DLQ replayer). The command is selected per service in docker-compose.yml.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY shared ./shared
COPY simulator ./simulator
COPY services ./services

RUN useradd --create-home --uid 10001 app
USER app

EXPOSE 8000 8002 8003 8765
CMD ["python", "-m", "services.api"]
