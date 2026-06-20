FROM apache/spark:3.5.1

USER root
ENV HOME=/tmp
ENV USER=spark
ENV LOGNAME=spark
ENV HADOOP_USER_NAME=spark
WORKDIR /opt/spark/app

COPY stream_processor.py .

RUN mkdir -p /tmp/spark-checkpoints
RUN mkdir -p /tmp/.ivy2

CMD ["/opt/spark/bin/spark-submit", "--conf", "spark.jars.ivy=/tmp/.ivy2", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3", "/opt/spark/app/stream_processor.py"]
