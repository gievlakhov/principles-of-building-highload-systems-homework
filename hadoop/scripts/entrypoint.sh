#!/usr/bin/env bash
set -euo pipefail

export HADOOP_MAPRED_HOME="${HADOOP_HOME}"

role="${1:?Specify a Hadoop role}"
shift

case "${role}" in
    namenode)
        if [[ ! -f /data/name/current/VERSION ]]; then
            hdfs namenode -format -nonInteractive
        fi

        exec hdfs namenode
        ;;

    datanode)
        exec hdfs datanode
        ;;

    resourcemanager)
        exec yarn resourcemanager
        ;;

    nodemanager)
        exec yarn nodemanager
        ;;

    init)
        exec /opt/hw/init.sh
        ;;

    *)
        exec "${role}" "$@"
        ;;
esac
