FROM apache/airflow:2.9.3-python3.11
USER airflow
# Install Celery + Postgres providers and project ETL dependencies.
# Do NOT reinstall apache-airflow itself (already in base image).
RUN pip install --no-cache-dir \
    "apache-airflow-providers-celery>=3.3" \
    "apache-airflow-providers-postgres>=5.5" \
    "pandas>=2.1,<3.0" \
    "scikit-learn>=1.3,<2.0" \
    "joblib>=1.3,<2.0" \
    "psycopg2-binary>=2.9,<3.0" \
    "jsonschema>=4.21,<5.0" \
    "openai>=1.10,<2.0" \
    "groq>=0.4,<2.0"
