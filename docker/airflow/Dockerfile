FROM apache/airflow:2.10.5-python3.11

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
