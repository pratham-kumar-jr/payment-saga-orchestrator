#!/usr/bin/env bash
# Every topic is created explicitly, with an explicit partition count and
# retention. auto.create.topics.enable is off, so a typo in a topic name is an
# error at startup instead of a silently empty topic (ADR-0004).
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:9092}"
K=/opt/kafka/bin/kafka-topics.sh

WEEK_MS=$((7 * 24 * 60 * 60 * 1000))
MONTH_MS=$((30 * 24 * 60 * 60 * 1000))

# Demo values. 3 on the main topics is a legibility choice, not a capacity one:
# one partition cannot show key-based routing and never rebalances.
# Production figures are in DESIGN.md §9.1.
MAIN_PARTITIONS=3
DLQ_PARTITIONS=1
RF=1  # single broker. Production is 3 with min.insync.replicas=2.

create() {
  local name=$1 parts=$2 retention=$3
  if $K --bootstrap-server "$BOOTSTRAP" --describe --topic "$name" >/dev/null 2>&1; then
    echo "  = $name (exists)"
    return
  fi
  $K --bootstrap-server "$BOOTSTRAP" --create \
     --topic "$name" \
     --partitions "$parts" \
     --replication-factor "$RF" \
     --config "retention.ms=$retention" \
     --config cleanup.policy=delete >/dev/null
  printf "  + %-34s %s partitions\n" "$name" "$parts"
}

# Every consumed topic gets a DLQ and nothing else. There are no retry tiers:
# retry belongs to the orchestrator's deadline, because a tier republishes the
# same messageId and the inbox skips it whenever the original handler
# succeeded, which makes tiers unable to recover a lost reply (DESIGN.md §8.1).
CONSUMED=(
  order.events
  order.commands
  payment.commands
  inventory.commands
  saga.replies
)

echo "creating topics on $BOOTSTRAP"

for topic in "${CONSUMED[@]}"; do
  create "$topic" "$MAIN_PARTITIONS" "$WEEK_MS"
  # One partition so a manual replay comes back in original order.
  create "${topic}.dlq" "$DLQ_PARTITIONS" "$MONTH_MS"
done

echo
echo "topics now on the broker:"
$K --bootstrap-server "$BOOTSTRAP" --list | sort | sed 's/^/  /'

TOTAL=$($K --bootstrap-server "$BOOTSTRAP" --list | grep -c . || true)
echo
echo "done: $TOTAL topics"
