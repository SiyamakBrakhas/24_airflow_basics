# Custom Airflow Docker Image
# This Dockerfile extends the official Airflow image with additional dependencies

FROM apache/airflow:2.7.3-python3.11

# Switch to root user to install system packages
USER root

# Install system dependencies
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        curl \
        git \
        vim \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Switch back to airflow user
USER airflow

# Copy Poetry configuration files
COPY pyproject.toml poetry.lock* ./

# Install Poetry
RUN pip install --user poetry

# Configure Poetry
ENV PATH="/home/airflow/.local/bin:$PATH"
RUN poetry config virtualenvs.create false

# Install Python dependencies using Poetry
RUN poetry install --no-dev --no-interaction --no-ansi

# Copy DAGs, plugins, and other project files
COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root plugins/ /opt/airflow/plugins/
COPY --chown=airflow:root config/ /opt/airflow/config/

# Set working directory
WORKDIR /opt/airflow

# Health check
HEALTHCHECK --interval=30s --timeout=30s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8080/health || exit 1

# Default command (can be overridden)
CMD ["airflow", "webserver"]
