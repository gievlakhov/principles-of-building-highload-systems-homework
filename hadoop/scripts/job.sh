#!/usr/bin/env bash
set -euo pipefail

mode="${1:-with-combiner}"
run_name="${2:-${mode}}"

if [[ "${mode}" != with-combiner && "${mode}" != without-combiner ]]; then
    printf 'Usage: job.sh with-combiner|without-combiner [run-name]\n' >&2
    exit 1
fi

if [[ ! "${run_name}" =~ ^[a-zA-Z0-9_-]+$ ]]; then
    printf 'Run name must contain only letters, digits, underscores or hyphens\n' >&2
    exit 1
fi

artifact_dir="/artifacts/hadoop/${run_name}"
output_path="/results/${run_name}"
streaming_jar="${HADOOP_HOME}/share/hadoop/tools/lib/hadoop-streaming-3.4.1.jar"
combiner_args=()

if [[ "${mode}" == with-combiner ]]; then
    combiner_args=(-combiner './events aggregate')
fi

mkdir -p "${artifact_dir}"
hdfs dfs -rm -r -f "${output_path}"

hadoop jar "${streaming_jar}" \
    -D "mapreduce.job.name=events-${run_name}" \
    -D mapreduce.job.reduces=1 \
    -D mapreduce.task.io.sort.mb=32 \
    -D mapreduce.map.combine.minspills=1 \
    -files /opt/hw/events \
    -input /datasets/events.csv \
    -output "${output_path}" \
    -mapper './events map' \
    -reducer './events aggregate' \
    "${combiner_args[@]}" \
    2>&1 | tee "${artifact_dir}/job.log"

hdfs dfs -cat "${output_path}/part-*" > "${artifact_dir}/result.tsv"

/opt/hw/events verify \
    -manifest /artifacts/hadoop/manifest.json \
    < "${artifact_dir}/result.tsv" \
    | tee "${artifact_dir}/verification.txt"

expected_bad="$(sed -n 's/.*"malformed": \([0-9]*\).*/\1/p' /artifacts/hadoop/manifest.json)"

if ! grep -Eq "MalformedRows=${expected_bad}$" "${artifact_dir}/job.log"; then
    printf 'MalformedRows counter does not match the generator manifest\n' >&2
    exit 1
fi

grep -E 'Map output records=|Reduce input records=|Combine input records=|Combine output records=|MalformedRows=' \
    "${artifact_dir}/job.log" \
    | tee "${artifact_dir}/counters.txt"
