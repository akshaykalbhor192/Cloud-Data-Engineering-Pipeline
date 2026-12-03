FROM apache/airflow:2.10.3-python3.11

COPY requirements-airflow.txt /tmp/requirements-airflow.txt
# Pin Airflow itself so pip can't upgrade/downgrade it while resolving extras.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt
