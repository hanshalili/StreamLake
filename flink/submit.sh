#!/bin/sh
# Hands the pipeline to Flink. Does nothing when it is running already.
set -eu
cd "$(dirname "$0")"

until jobs=$(flink list 2>&1); do
    echo "Waiting for Flink."
    sleep 2
done
if echo "$jobs" | grep -q streamlake; then
    echo "The pipeline is running already."
    exit
fi

# After a full stop, carry on from the newest checkpoint. Starting over would write every row twice.
newest=$(ls -t /checkpoints/*/chk-*/_metadata 2>/dev/null | head -n 1)
if [ -n "$newest" ]; then
    echo "Carrying on from $newest"
    set -- "-Dexecution.state-recovery.path=file://$(dirname "$newest")"
fi
sql-client.sh "$@" -i "catalog/${CATALOG:-local}.sql" -f pipeline.sql

# The SQL client reports success even when it could not run a statement, so look for the job itself.
flink list | grep streamlake
