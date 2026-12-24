FROM apache/spark:4.0.1-python3

USER root
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
 && mkdir -p /opt/ivy /opt/checkpoints /opt/app \
 && chown -R spark:spark /opt/ivy /opt/checkpoints /opt/app

# Connecteurs Kafka et PostgreSQL téléchargés une fois, à la construction de l'image :
# démarrage plus rapide et aucune dépendance au réseau au lancement des jobs.
ENV SPARK_PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,org.postgresql:postgresql:42.7.7 \
    SPARK_IVY=/opt/ivy
COPY --chown=spark:spark warm_packages.py /tmp/warm_packages.py
USER spark
RUN /opt/spark/bin/spark-submit --conf spark.jars.ivy=$SPARK_IVY --packages "$SPARK_PACKAGES" \
        /tmp/warm_packages.py

# pyspark et py4j fournis par Spark lui-même (même version que le cluster), puis notre code.
ENV PYTHONPATH=/opt/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
    PYTHONUNBUFFERED=1
WORKDIR /opt/app
