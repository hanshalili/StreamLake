FROM flink:1.18.1-scala_2.12-java11

# Install Python 3.11
RUN apt-get update && apt-get install -y \
    python3.11 \
    python3.11-dev \
    python3-pip \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN ln -sf /usr/bin/python3.11 /usr/bin/python3 && \
    ln -sf /usr/bin/python3.11 /usr/bin/python

# Install PyFlink
RUN pip3 install --no-cache-dir \
    apache-flink==1.18.1 \
    apache-flink-libraries==1.18.1

# Download connector JARs into Flink lib directory
RUN curl -fsSL -o /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar

RUN curl -fsSL -o /opt/flink/lib/iceberg-flink-runtime-1.18-1.5.2.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-flink-runtime-1.18/1.5.2/iceberg-flink-runtime-1.18-1.5.2.jar

RUN curl -fsSL -o /opt/flink/lib/aws-java-sdk-bundle-1.12.648.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.648/aws-java-sdk-bundle-1.12.648.jar

RUN curl -fsSL -o /opt/flink/lib/hadoop-aws-3.3.4.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar

# Copy Flink job scripts
COPY jobs/ /opt/flink/jobs/

ENV PYFLINK_PYTHON=/usr/bin/python3.11
