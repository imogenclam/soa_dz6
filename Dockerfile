FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --disable-pip-version-check --no-cache-dir -r requirements.txt
COPY schemas schemas
COPY infra/schema.cql infra/schema.cql
COPY warehouse warehouse
COPY tests tests
