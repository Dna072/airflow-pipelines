FROM apache/airflow:2.6.0

# Copy plugins directory into the image
COPY plugins/ /opt/airflow/plugins
COPY set_connections_and_variables.py /opt/airflow/setup_env.py
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt

COPY --chmod=0755 set_connections_and_variables.sh /opt/airflow/set_connections_and_variables.sh