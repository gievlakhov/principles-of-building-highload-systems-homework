FROM --platform=linux/amd64 apache/hadoop:3.4.1 AS distribution
FROM golang:1.27.3-bookworm AS build

WORKDIR /src

COPY go.mod go.sum ./
COPY cmd/events ./cmd/events
COPY internal/events ./internal/events

RUN CGO_ENABLED=0 go build -trimpath -o /out/events ./cmd/events

FROM eclipse-temurin:11-jre-jammy

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_LOG_DIR=/tmp/hadoop-logs \
    HADOOP_HEAPSIZE_MAX=256 \
    HADOOP_USER_NAME=root \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:$PATH

COPY --from=distribution /opt/hadoop/bin /opt/hadoop/bin
COPY --from=distribution /opt/hadoop/sbin /opt/hadoop/sbin
COPY --from=distribution /opt/hadoop/libexec /opt/hadoop/libexec
COPY --from=distribution /opt/hadoop/etc /opt/hadoop/etc
COPY --from=distribution /opt/hadoop/share/hadoop/common /opt/hadoop/share/hadoop/common
COPY --from=distribution /opt/hadoop/share/hadoop/hdfs /opt/hadoop/share/hadoop/hdfs
COPY --from=distribution /opt/hadoop/share/hadoop/mapreduce /opt/hadoop/share/hadoop/mapreduce
COPY --from=distribution /opt/hadoop/share/hadoop/yarn /opt/hadoop/share/hadoop/yarn
COPY --from=distribution /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.1.jar /opt/hadoop/share/hadoop/tools/lib/
COPY --from=build /out/events /opt/hw/events
COPY hadoop/conf/ /opt/hadoop/etc/hadoop/
COPY hadoop/scripts/ /opt/hw/

RUN mkdir -p /data/name /data/data /data/yarn /artifacts \
    && chmod +x /opt/hw/*.sh

WORKDIR /opt/hw

ENTRYPOINT ["/opt/hw/entrypoint.sh"]
