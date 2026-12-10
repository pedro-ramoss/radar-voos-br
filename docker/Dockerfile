# Imagem do Airflow com Java + PySpark + Delta Lake e o pacote radar_voos instalado.
ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless make \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
WORKDIR /opt/radar

# Dependências primeiro (melhor cache de camadas), depois o código.
COPY --chown=airflow:root pyproject.toml README.md ./
COPY --chown=airflow:root src ./src
RUN pip install --no-cache-dir -e ".[analise,dev]"

# Baixa os JARs do Delta durante o build para a pipeline não depender do Maven em runtime.
COPY --chown=airflow:root config ./config
RUN RADAR_DATA_DIR=/tmp/radar-warmup python -c "from radar_voos.spark import criar_spark; criar_spark().stop()" \
    && rm -rf /tmp/radar-warmup

ENV RADAR_CONFIG=/opt/radar/config/config.yaml \
    RADAR_DATA_DIR=/opt/radar/data \
    PYTHONPATH=/opt/radar
