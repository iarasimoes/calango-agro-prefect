FROM python:3.12-slim
WORKDIR /opt/calango
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/opt/calango
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY flows ./flows
COPY scripts ./scripts
COPY tests ./tests
COPY prefect.yaml .
