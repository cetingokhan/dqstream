# The tools DQStream is compared with, and the adapters that make them do the same work.
# Benchmark tooling only: nothing here is part of DQStream or of its release image.
# Built by ./dqdev compare; see README.md. Everything is pinned, images by digest.

# Spark, its Java and its Scala compiler.
FROM apache/spark:3.5.10-scala2.12-java17-ubuntu@sha256:41da384441fd153220c33f6a73f95a7b44ae0a2ecf188d57cf265eec465b9dd8 AS spark
USER root
WORKDIR /opt/adapter
COPY deequ/jars.sha256 .
RUN set -eu; mkdir jars classes; \
    while read -r sum path; do \
        file="jars/$(basename "$path")"; \
        wget -q -O "$file" "https://repo1.maven.org/maven2/$path"; \
        echo "$sum  $file" | sha256sum -c -; \
    done < jars.sha256
COPY deequ/Adapter.scala .
# spark-shell brings the compiler along, so no build tool is needed.
RUN "$JAVA_HOME/bin/java" -cp '/opt/spark/jars/*' scala.tools.nsc.Main \
    -deprecation -feature -Xfatal-warnings \
    -cp "$(echo /opt/spark/jars/*.jar jars/*.jar | tr ' ' ':')" -d classes Adapter.scala

# Flink with its Kafka connector.
FROM flink:2.3.1-scala_2.12-java17@sha256:d2241f443a23b2283a8e95286cc604f48a6d6e3d721157c65f758e49d321bf11 AS flink
USER root
RUN set -eu; cd /opt/flink/lib; \
    wget -q "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar"; \
    echo "08630bfc4bf1e82cf8d65fbdb04a97967216fc44acd4215708f9a5256fd2928a  flink-sql-connector-kafka-5.1.0-2.3.jar" \
        | sha256sum -c -

# Our function for Flink; its image has no Java compiler.
FROM spark AS look
COPY --from=flink /opt/flink/lib /flink
COPY flink/Look.java .
RUN mkdir look && "$JAVA_HOME/bin/javac" -cp '/flink/*' -d look Look.java \
    && "$JAVA_HOME/bin/jar" cf look.jar -C look .

# Arroyo, as its project releases it.
FROM flink AS arroyo
USER root
RUN set -eu; cd /tmp; \
    case "$(uname -m)" in \
        aarch64) sum=2c10acd99a1198cb64a9ef3ec3ec993c2097acffd8265da836b026226b5ff934 ;; \
        x86_64) sum=3e4a30603df9782b6e0a44f1f43d24be251c88c64aa091176dc12e2436fb34a6 ;; \
    esac; \
    name="arroyo-linux-$(uname -m)"; \
    wget -q "https://github.com/ArroyoSystems/arroyo/releases/download/v0.16.0/$name.tar.gz"; \
    echo "$sum  $name.tar.gz" | sha256sum -c -; \
    tar xzf "$name.tar.gz"; mkdir /opt/arroyo; cp "$name/arroyo" /opt/arroyo/

FROM python:3.12-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark/jars /opt/spark/jars
COPY --from=spark /opt/adapter/jars /opt/deequ/jars
COPY --from=spark /opt/adapter/classes /opt/deequ/classes
COPY streamdaq/requirements.txt /opt/streamdaq/
RUN pip install --no-cache-dir --require-hashes -r /opt/streamdaq/requirements.txt
COPY --from=flink /opt/flink /opt/flink
COPY --from=look /opt/adapter/look.jar /opt/flink/lib/
COPY --from=arroyo /opt/arroyo /opt/arroyo
COPY sql/queries.py /opt/sql/
COPY deequ/run.sh /opt/deequ/run
COPY flink/run.sh /opt/flink/run
COPY arroyo/run.sh /opt/arroyo/run
COPY streamdaq/adapter.py /opt/streamdaq/
COPY streamdaq/run.sh /opt/streamdaq/run
COPY limits.sh /opt/limits
RUN chmod +x /opt/deequ/run /opt/streamdaq/run /opt/flink/run /opt/arroyo/run \
    /opt/limits
ENTRYPOINT ["/opt/limits"]
