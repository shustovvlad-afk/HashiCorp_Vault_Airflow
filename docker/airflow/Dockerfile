FROM apache/airflow:2.10.5-python3.11

# Провайдер hashicorp и postgres уже есть в образе; добавляем MS SQL.
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      apache-airflow-providers-microsoft-mssql \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"

# Свой secrets backend (AppRole из файлов + динамические учётки БД).
COPY --chown=airflow:root lib/ /opt/airflow/lib/
ENV PYTHONPATH=/opt/airflow/lib
