#!/usr/bin/env bash
# ==============================================================================
# Experiments 3 & 4 Automated Execution Runner (for Thiện)
# Usage:
#   1. Make sure Docker Desktop is running.
#   2. Run this script from repo root: ./scripts/run_experiments_3_and_4.sh
# ==============================================================================
set -e

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_DIR/docker"

EXEC_TTY="-i"
if [ -t 1 ]; then
    EXEC_TTY="-it"
fi

EXECUTOR_MEMORY="${EXECUTOR_MEMORY:-1200m}"
DRIVER_MEMORY="${DRIVER_MEMORY:-1g}"

wait_for_workers() {
    local expected=$1
    echo "⏳ Waiting for Spark Master to register $expected ALIVE worker(s)..."
    for _ in $(seq 1 30); do
        local alive
        alive=$(curl -s http://localhost:8080/json/ | python3 -c "import sys,json; d=json.load(sys.stdin); print(len([w for w in d.get('workers',[]) if w.get('state')=='ALIVE']))" 2>/dev/null || echo "0")
        if [ "$alive" = "$expected" ]; then
            echo "✅ Spark Master reports $alive ALIVE worker(s)."
            return 0
        fi
        sleep 2
    done
    echo "⚠️ Proceeding after wait (Spark Master reported $alive ALIVE worker(s), expected $expected)."
}

echo "========================================================================"
echo "🚀 STARTING BENCHMARK EXPERIMENTS 3 & 4 ON SPARK CLUSTER"
echo "   EXECUTOR_MEMORY=${EXECUTOR_MEMORY} | DRIVER_MEMORY=${DRIVER_MEMORY}"
echo "========================================================================"

if ! docker info > /dev/null 2>&1; then
    echo "❌ Error: Docker daemon is not running! Please start Docker Desktop first."
    exit 1
fi

echo "📦 Ensuring cluster is running with exactly 2 workers initially..."
docker compose stop spark-worker-3 || true
docker compose up -d spark-master spark-worker-1 spark-worker-2 jupyter
wait_for_workers 2

echo ""
echo "========================================================================"
echo "🧪 EXPERIMENT 3: DATA SCALABILITY (2M -> 5M -> 10M rows, 2 Workers)"
echo "========================================================================"

echo "▶️ [Exp 3.1] Running 2,000,000 rows..."
docker exec $EXEC_TTY jupyter-pyspark bash -c \
    "cd /home/jovyan/src/ml_experiments && EXECUTOR_MEMORY=${EXECUTOR_MEMORY} DRIVER_MEMORY=${DRIVER_MEMORY} spark-submit run_pipeline.py --rows 2000000 --label exp3_2M"

echo "▶️ [Exp 3.2] Running 5,000,000 rows..."
docker exec $EXEC_TTY jupyter-pyspark bash -c \
    "cd /home/jovyan/src/ml_experiments && EXECUTOR_MEMORY=${EXECUTOR_MEMORY} DRIVER_MEMORY=${DRIVER_MEMORY} spark-submit run_pipeline.py --rows 5000000 --label exp3_5M"

echo "▶️ [Exp 3.3] Running 10,000,000 rows..."
docker exec $EXEC_TTY jupyter-pyspark bash -c \
    "cd /home/jovyan/src/ml_experiments && EXECUTOR_MEMORY=${EXECUTOR_MEMORY} DRIVER_MEMORY=${DRIVER_MEMORY} spark-submit run_pipeline.py --rows 10000000 --label exp3_10M"

echo ""
echo "========================================================================"
echo "🧪 EXPERIMENT 4: HORIZONTAL RESOURCE SCALING (1 -> 2 -> 3 Workers)"
echo "========================================================================"

echo "▶️ [Exp 4.1] Scaling cluster to 1 Worker..."
docker compose stop spark-worker-2 spark-worker-3 || true
docker compose up -d spark-worker-1
wait_for_workers 1
docker exec $EXEC_TTY jupyter-pyspark bash -c \
    "cd /home/jovyan/src/ml_experiments && EXECUTOR_MEMORY=${EXECUTOR_MEMORY} DRIVER_MEMORY=${DRIVER_MEMORY} spark-submit run_pipeline.py --label exp4_1w"

echo "▶️ [Exp 4.2] Scaling cluster to 2 Workers..."
docker compose stop spark-worker-3 || true
docker compose up -d spark-worker-1 spark-worker-2
wait_for_workers 2
docker exec $EXEC_TTY jupyter-pyspark bash -c \
    "cd /home/jovyan/src/ml_experiments && EXECUTOR_MEMORY=${EXECUTOR_MEMORY} DRIVER_MEMORY=${DRIVER_MEMORY} spark-submit run_pipeline.py --label exp4_2w"

echo "▶️ [Exp 4.3] Scaling cluster to 3 Workers..."
docker compose up -d spark-worker-1 spark-worker-2 spark-worker-3
wait_for_workers 3
docker exec $EXEC_TTY jupyter-pyspark bash -c \
    "cd /home/jovyan/src/ml_experiments && EXECUTOR_MEMORY=${EXECUTOR_MEMORY} DRIVER_MEMORY=${DRIVER_MEMORY} spark-submit run_pipeline.py --label exp4_3w"

echo ""
echo "========================================================================"
echo "🎉 ALL BENCHMARKS COMPLETED! Results appended to results/pipeline_runs.csv"
echo "========================================================================"
