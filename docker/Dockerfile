FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu
USER root

ENV SPARK_HOME=/opt/spark
ENV PATH="/opt/spark/bin:${PATH}"
ENV PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/app/src"

RUN pip3 install --no-cache-dir numpy==1.26.4 pandas==2.2.3 matplotlib==3.9.4 \
    kafka-python==2.0.2 jupyterlab==4.4.9 pytest==8.3.5

# Télécharge GraphFrames et le connecteur Kafka (et leurs dépendances) pendant le build.
RUN echo "pass" > /tmp/noop.py && \
    spark-submit --conf spark.jars.ivy=/tmp/ivy \
      --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7 \
      /tmp/noop.py && \
    cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && \
    python3 -c "import glob,site,zipfile; j=glob.glob('/opt/spark/jars/*graphframes*.jar')[0]; z=zipfile.ZipFile(j); z.extractall(site.getsitepackages()[0], [n for n in z.namelist() if n.startswith('graphframes/')])" && \
    rm -rf /tmp/ivy /tmp/noop.py

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
WORKDIR /app
