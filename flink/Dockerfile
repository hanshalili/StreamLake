# Flink, with what it needs to read from Kafka and to write Iceberg tables.
FROM flink:2.3.1-java21

ENV JARS=https://repo1.maven.org/maven2
WORKDIR /opt/flink/lib
ADD --chmod=644 --checksum=sha256:08630bfc4bf1e82cf8d65fbdb04a97967216fc44acd4215708f9a5256fd2928a \
    $JARS/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar ./
ADD --chmod=644 --checksum=sha256:c79bbee8792b1115c321e4be99fab3fb36db0bf8fa2bba24b481e6da14416de3 \
    $JARS/org/apache/iceberg/iceberg-flink-runtime-2.3/1.12.0/iceberg-flink-runtime-2.3-1.12.0.jar ./
ADD --chmod=644 --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    $JARS/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar ./
# Iceberg needs Hadoop's classes, even where no Hadoop is running.
ADD --chmod=644 --checksum=sha256:6443332781f26a7199009d9517cd1eb013fbf54ca1c9759a2a9e487542b1d52a \
    $JARS/org/apache/hadoop/hadoop-client-api/3.4.3/hadoop-client-api-3.4.3.jar ./
ADD --chmod=644 --checksum=sha256:bd20267b0555766ae84697dd888f074ca326d8e2ec3c0008928a6ac2966c67de \
    $JARS/org/apache/hadoop/hadoop-client-runtime/3.4.3/hadoop-client-runtime-3.4.3.jar ./
ADD --chmod=644 --checksum=sha256:f8ead8943401081dea0aa824b5b1ba40a0e4ed297a572a0f02258150a0b62357 \
    $JARS/commons-logging/commons-logging/1.3.6/commons-logging-1.3.6.jar ./

WORKDIR /opt/flink
# Volumes take over the owner of the folder they are mounted on, and Flink does not run as root.
USER root
RUN mkdir /checkpoints /warehouse && chown flink:flink /checkpoints /warehouse
USER flink
