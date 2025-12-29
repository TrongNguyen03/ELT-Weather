FROM apache/airflow:2.9.0

# Chuyển sang user airflow để cài pip packages
USER airflow

# Copy file requirements
COPY requirements.txt /tmp/requirements.txt

# Cài Python packages + dbt CLI
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /tmp/requirements.txt
