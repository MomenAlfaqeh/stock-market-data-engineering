FROM apache/airflow:slim-3.1.7-python3.11
USER airflow
ARG WITH_SNOWFLAKE=0
COPY analytics.txt cloud.txt /tmp/
RUN python -m venv /opt/airflow/labenv && \
    /opt/airflow/labenv/bin/python -m pip install --no-cache-dir --only-binary=:all: -r /tmp/analytics.txt && \
    if [ "$WITH_SNOWFLAKE" = "1" ]; then /opt/airflow/labenv/bin/python -m pip install --no-cache-dir --only-binary=:all: -r /tmp/cloud.txt; fi
RUN /opt/airflow/labenv/bin/python -m pip install --no-cache-dir --only-binary=:all: confluent-kafka==2.16.2
