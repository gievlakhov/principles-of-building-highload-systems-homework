#!/usr/bin/env bash
set -euo pipefail

artifact_dir=/artifacts/hadoop
input_path=/datasets/events.csv

mkdir -p "${artifact_dir}"

for attempt in {1..60}; do
    report="$(hdfs dfsadmin -report)"

    if grep -q 'Live datanodes (3)' <<< "${report}"; then
        break
    fi

    if [[ "${attempt}" -eq 60 ]]; then
        printf 'Three DataNodes did not become available\n' >&2
        exit 1
    fi

    sleep 3
done

if [[ ! -f "${artifact_dir}/events.csv" || ! -f "${artifact_dir}/manifest.json" ]]; then
    /opt/hw/events generate \
        -output "${artifact_dir}/events.csv" \
        -manifest "${artifact_dir}/manifest.json"
fi

hdfs dfs -mkdir -p /datasets /results

if ! hdfs dfs -test -e "${input_path}"; then
    hdfs dfs -put -f "${artifact_dir}/events.csv" "${input_path}.uploading"
    hdfs dfs -mv "${input_path}.uploading" "${input_path}"
fi

hdfs dfs -setrep -w 3 "${input_path}"
hdfs fsck "${input_path}" -files -blocks -locations | tee "${artifact_dir}/fsck-initial.txt"
hdfs dfsadmin -report > "${artifact_dir}/datanodes.txt"

printf '\nHadoop initialization complete. Reference totals:\n'
cat "${artifact_dir}/manifest.json"
