FROM python:3.11-slim

RUN pip install --no-cache-dir \
    "mlflow==2.19.0" \
    "sqlalchemy>=2.0,<2.1" \
    "psycopg2-binary>=2.9"

RUN mkdir -p /mlflow/artifacts

EXPOSE 5000

CMD ["mlflow", "server", \
     "--host", "0.0.0.0", \
     "--port", "5000", \
     "--backend-store-uri", "postgresql://postgres:postgres@postgres:5432/mlflow", \
     "--serve-artifacts", \
     "--artifacts-destination", "/mlflow/artifacts"]
