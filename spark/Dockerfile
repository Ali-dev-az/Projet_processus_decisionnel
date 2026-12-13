FROM apache/spark:4.1.2

USER root

# Pre-download Delta Lake, Kafka, Hadoop-AWS (S3A), and PostgreSQL JDBC jars into /opt/spark/jars
RUN mkdir -p /tmp/ivy && \
    printf 'print("Maven packages resolved")\n' > /tmp/resolve.py && \
    /opt/spark/bin/spark-submit \
      --master local[1] \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages io.delta:delta-spark_2.13:4.1.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.2,org.apache.hadoop:hadoop-aws:3.4.2,org.postgresql:postgresql:42.7.4 \
      /tmp/resolve.py && \
    cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && \
    rm -rf /tmp/ivy /tmp/resolve.py /root/.ivy2 /root/.ivy2.5.2

# Python dependencies for Delta Lake, Great Expectations, and PostgreSQL sync
RUN pip3 install --no-cache-dir --no-deps "delta-spark==4.1.0" && \
    pip3 install --no-cache-dir \
    "pandas>=2.0" \
    "pyarrow>=14.0" \
    "deltalake>=0.18.0" \
    "s3fs>=2024.0" \
    "great-expectations==1.25.0" \
    "psycopg2-binary>=2.9" \
    "requests>=2.31"

RUN pip3 install --no-cache-dir \
    "mlflow==2.19.0" \
    "scikit-learn>=1.3"

COPY conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
RUN ln -sf /usr/bin/python3 /usr/local/bin/python && \
    ln -sf /opt/spark/bin/spark-submit /usr/local/bin/spark-submit && \
    chown -R spark:spark /opt/spark/conf /opt/spark/jars

USER spark
