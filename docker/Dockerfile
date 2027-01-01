# Base Debian + PySpark installé par pip (contourne l'image apache/spark).
FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==3.5.7 numpy==1.26.4 pandas==2.2.3 matplotlib==3.9.4 \
    kafka-python==2.0.2 jupyterlab==4.4.9 pytest==8.3.5

# Mêmes chemins que l'ancienne image : /opt/spark pointe sur l'installation pip.
RUN ln -s /usr/local/lib/python3.11/site-packages/pyspark /opt/spark && mkdir -p /opt/spark/conf

ENV SPARK_HOME=/opt/spark
ENV PATH="/opt/spark/bin:${PATH}"
ENV PYTHONPATH="/app/src"
ENV PYSPARK_PYTHON=python3

ENV MVN=https://repo1.maven.org/maven2
ADD --chmod=644 https://repos.spark-packages.org/graphframes/graphframes/0.8.3-spark3.5-s_2.12/graphframes-0.8.3-spark3.5-s_2.12.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.7/spark-sql-kafka-0-10_2.12-3.5.7.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.7/spark-token-provider-kafka-0-10_2.12-3.5.7.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

RUN python3 -c "import site,zipfile; z=zipfile.ZipFile('/opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar'); n=[x for x in z.namelist() if x.startswith('graphframes/')]; assert n, 'module Python absent du jar'; z.extractall(site.getsitepackages()[0], n)"

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
WORKDIR /app
