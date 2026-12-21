FROM apache/airflow:2.10.5-python3.11

# Только для песочницы: mc, чтобы смотреть файлы в поде (af dag → mc). В prod не нужен.
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends mc \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
USER airflow

# Зависимости — в docker/airflow/requirements.txt. apache-airflow закреплён на версии
# базового образа, чтобы pip его не обновил; остальные версии берутся из constraints.
COPY --chown=airflow:root docker/airflow/requirements.txt /requirements.txt
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      -r /requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"

# Модуль vault_db: DAG получает подключение к базе, пароль берётся из Vault.
COPY --chown=airflow:root lib/ /opt/airflow/lib/
ENV PYTHONPATH=/opt/airflow/lib
