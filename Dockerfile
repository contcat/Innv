FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .
ENV DB_PATH=/data/trades.db
# Render sets $PORT automatically; falls back to 8000 elsewhere.
# One worker only: the background poller must run exactly once.
CMD uvicorn app:app --host 0.0.0.0 --port ${PORT:-8000} --workers 1
