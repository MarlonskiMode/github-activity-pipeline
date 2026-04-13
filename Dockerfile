FROM apache/airflow:2.8.1-python3.11
RUN pip install --no-cache-dir \
    apache-airflow-providers-snowflake==5.3.0 \
    snowflake-connector-python==3.6.0 \
    requests==2.31.0 \
    boto3==1.34.0
