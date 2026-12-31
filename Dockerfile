FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY api.py db.py producer.py worker.py effects.py reaper.py dispatcher.py ./
COPY static/ ./static/
RUN useradd --create-home app
USER app
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000"]
