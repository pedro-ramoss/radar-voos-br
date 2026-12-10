# Imagem do Airflow com Java + PySpark + Delta Lake e o pacote radar_voos instalado.
ARG AIRFLOW_VERSION=3.4.0
FROM apache/airflow:${AIRFLOW_VERSION}-python3.11

USER root
# Java para o Spark. O pacote ca-certificates-java não gera o truststore nesta imagem
# (Debian minimalista), então ele é montado a partir dos certificados do sistema.
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless make \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /tmp/ca /etc/ssl/certs/java \
    && cd /tmp/ca \
    && awk '/BEGIN CERT/{n++} {print > ("c" n ".pem")}' /etc/ssl/certs/ca-certificates.crt \
    && for f in c*.pem; do \
         keytool -importcert -noprompt -storetype JKS -storepass changeit \
           -keystore /etc/ssl/certs/java/cacerts -alias "$f" -file "$f" > /dev/null; \
       done \
    && rm -rf /tmp/ca \
    && JAVA_DIR="$(dirname "$(dirname "$(readlink -f /usr/bin/java)")")" \
    && ln -sfn "$JAVA_DIR" /usr/lib/jvm/default-java \
    && mkdir -p "$JAVA_DIR/lib/security" \
    && ln -sf /etc/ssl/certs/java/cacerts "$JAVA_DIR/lib/security/cacerts"

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
WORKDIR /opt/radar

# Dependências primeiro (melhor cache de camadas), depois o código.
COPY --chown=airflow:root pyproject.toml README.md ./
COPY --chown=airflow:root src ./src
RUN pip install --no-cache-dir -e ".[analise,dev]"

# Baixa os JARs do Delta durante o build para a pipeline não depender do Maven em runtime.
COPY --chown=airflow:root config ./config
RUN RADAR_DATA_DIR=/tmp/radar-warmup python -c "from radar_voos.spark import criar_spark; criar_spark().stop()" \
    && rm -rf /tmp/radar-warmup \
    && chmod -R g+rwX /home/airflow/.ivy2.5.2

ENV RADAR_CONFIG=/opt/radar/config/config.yaml \
    RADAR_DATA_DIR=/opt/radar/data \
    PYTHONPATH=/opt/radar
