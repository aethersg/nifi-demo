FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY monitoring/pipeline-metrics-bridge/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY monitoring/pipeline-metrics-bridge/bridge.py /app/bridge.py

EXPOSE 9109

CMD ["python", "/app/bridge.py"]
