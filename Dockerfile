# syntax=docker/dockerfile:1
FROM apache/airflow:3.4.0-python3.12

# o warehouse do projeto 07, em versão fixa
ADD --chown=airflow:root https://github.com/amaral-code/dbt-novatech-warehouse.git#v1.0.0 /opt/dbt07

# o dbt fica em outro ambiente: as dependências dele brigam com as do Airflow
USER airflow
RUN python -m venv /home/airflow/dbt && /home/airflow/dbt/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0

COPY requirements-airflow.txt /
RUN pip install --no-cache-dir "apache-airflow==3.4.0" -r /requirements-airflow.txt \
      -c https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt
COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root pipeline /opt/airflow/plugins/pipeline

ENV DBT_PROJETO=/opt/dbt07 DBT_BIN=/home/airflow/dbt/bin/dbt PIPELINE_DADOS=/opt/airflow/dados PYTHONPATH=/opt/airflow/plugins
