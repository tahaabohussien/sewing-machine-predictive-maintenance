# Same Spark version that saved the Phase 1 model
FROM apache/spark:4.3.0-python3
USER root
RUN pip install --no-cache-dir numpy "pymongo==4.*"
# Download the Kafka connector and its dependencies at build time, so the demo needs no internet.
RUN /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
      /opt/spark/examples/src/main/python/pi.py 1 \
 && cp /tmp/ivy/jars/*.jar /opt/spark/jars/ && rm -rf /tmp/ivy
WORKDIR /app
COPY *.py limits.json ./
ENV PYTHONUNBUFFERED=1
CMD /opt/spark/bin/spark-submit --master "local[4]" --driver-memory ${DRIVER_MEM:-2g} stream.py
