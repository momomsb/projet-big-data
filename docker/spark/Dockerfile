# Spark 3.5.7 (Scala 2.12, Java 11, Python 3) + JupyterLab + spark-avro + happybase
FROM apache/spark:3.5.7-scala2.12-java11-python3-ubuntu

USER root

# Connecteur Avro (non inclus dans la distribution Spark)
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-avro_2.12/3.5.7/spark-avro_2.12-3.5.7.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/spark-avro_2.12-3.5.7.jar

COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt \
 && ln -s "$(ls /opt/spark/python/lib/py4j-*-src.zip)" /opt/spark/python/lib/py4j-src.zip

ENV SPARK_HOME=/opt/spark \
    HADOOP_CONF_DIR=/etc/hadoop/conf \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYSPARK_PYTHON=python3 \
    PATH="${PATH}:/opt/spark/bin" \
    HOME=/root

WORKDIR /workspace
EXPOSE 8888 4040

# On remplace l'entrypoint Kubernetes de l'image officielle
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root", \
     "--ServerApp.token=", "--ServerApp.password=", "--ServerApp.root_dir=/workspace"]
