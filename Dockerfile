# Ambiente reprodutível da prova (Big Data, 2º sem/2026)
# Base: Python 3.10 slim + OpenJDK 17 (runtime do Spark) + libs pinadas.
# A correção constrói esta imagem sem alterá-la e executa ./run.sh
# dentro do container SEM rede — todas as dependências são instaladas
# na build.

# bookworm: trixie (atual slim) removeu openjdk-17 dos repositórios
FROM python:3.10-slim-bookworm

# --- JDK 17 (necessário ao Spark) --------------------------------------
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# --- Dependências Python (cache de camadas: só requirements antes) ------
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# O requirements.txt do enunciado não traz FastAPI/uvicorn, necessários ao
# estágio api (escolha justificada em docs/DECISOES.md). Versões fixas,
# compatíveis com Python 3.10.
RUN pip install --no-cache-dir fastapi==0.110.0 uvicorn==0.29.0

# --- Spark aponta para o próprio Python do container --------------------
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
# O container roda SEM rede: sem DNS, o hostname não resolve e o Spark
# falharia ao determinar o IP local. SPARK_LOCAL_IP=127.0.0.1 evita a
# resolução de nome e permite Spark local[*] offline.
ENV SPARK_LOCAL_IP=127.0.0.1
ENV SPARK_MASTER_HOST=127.0.0.1
ENV SPARK_SUBMIT_OPTS="-Dio.netty.tryReflectionSetAccessible=true"

# --- Código do projeto ---------------------------------------------------
COPY . /app

# run.sh é o entrypoint da correção (executado sem rede).
RUN chmod +x /app/run.sh 2>/dev/null || true

CMD ["/app/run.sh"]
