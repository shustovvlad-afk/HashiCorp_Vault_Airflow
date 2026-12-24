# Airflow 2.8.4 на Python 3.9 (в prod, git.bi.group/mdm/airflow/airflow, — 2.10.3 на Python 3.9).
FROM apache/airflow:2.8.4-python3.9

# Только для песочницы: mc, чтобы смотреть файлы в поде (af dag → mc). В prod не нужен.
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends mc \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
USER airflow

# Остальные версии — из constraints Airflow 2.8.4; строки пакетов, которые закреплены в
# requirements.txt по prod, из constraints убираются, иначе pip откажется ставить.
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
COPY --chown=airflow:root docker/airflow/requirements.txt /requirements.txt
RUN curl -fsSL -o /tmp/constraints.txt \
      "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.9.txt" \
 && pinned=$(sed -n 's/^\([A-Za-z0-9_.-]*\)==.*/\1/p' /requirements.txt | tr '_' '-' | paste -sd'|') \
 && grep -viE "^(${pinned//-/[-_]})==" /tmp/constraints.txt > /tmp/constraints-free.txt \
 && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt \
      --constraint /tmp/constraints-free.txt \
 && rm -f /tmp/constraints*.txt

# Модуль vault_db: DAG получает подключение к базе, пароль берётся из Vault.
COPY --chown=airflow:root lib/ /opt/airflow/lib/
ENV PYTHONPATH=/opt/airflow/lib

# Общая проверка доступности метабазы для запуска в Docker.
# Kubernetes использует собственные probes для компонентов Airflow.
# Вывод скрыт: ошибки подключения не должны попадать в Docker health log.
HEALTHCHECK --interval=60s --timeout=30s --start-period=60s --retries=3 \
    CMD airflow db check >/dev/null 2>&1 || exit 1
