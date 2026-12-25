set -euo pipefail

bash scripts/consumer-failure.sh
bash scripts/broker-failure.sh
bash scripts/key-order.sh
