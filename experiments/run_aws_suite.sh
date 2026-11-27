#!/usr/bin/env bash
# Runs the crash and performance experiments on the AWS measurement host, once per outbox
# transport, with the same parameters as the committed local runs.
#
# Usage: experiments/run_aws_suite.sh <webhook-events-queue-url> <dead-letter-queue-url> <results-dir>
# Run from the repository root on the host created by `terraform apply -var-file=aws.tfvars`
# in the aws workspace. The instance role supplies SQS credentials.
set -euo pipefail

queue_url=$1
dlq_url=$2
out=$3
java_bin=${JAVA_BIN:-/usr/bin/java}
k6_bin=${K6_BIN:-$HOME/k6}

export PYTHON=python3.11
export MESSAGE_RELAY_EC2=1
export AWS_REGION=${AWS_REGION:-us-east-1}

mkdir -p "$out/sqs"
depth_log="$out/sqs/queue-depth.jsonl"

record_depth() {
  local phase=$1 name url
  for name in events dlq; do
    url=$queue_url
    [ "$name" = dlq ] && url=$dlq_url
    aws sqs get-queue-attributes --queue-url "$url" \
      --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible \
      --query Attributes --output json |
      python3.11 -c 'import json, sys, datetime; a = json.load(sys.stdin); print(json.dumps({"capturedAt": datetime.datetime.now(datetime.timezone.utc).isoformat(), "phase": sys.argv[1], "queue": sys.argv[2], **{k: int(v) for k, v in a.items()}}))' "$phase" "$name" >>"$depth_log"
  done
}

crash() {
  python3.11 experiments/run_crash_experiment.py --crashes 50 --messages-per-cycle 8 --java-bin "$java_bin"
}

performance() {
  python3.11 experiments/run_performance_experiment.py --duration 20s --warmup 5s --vus 12 \
    --receiver-delay-ms 30 --java-bin "$java_bin" --k6-bin "$k6_bin"
}

# The queue outlives each run's fresh database, so the crash runs go before the performance runs,
# which leave a backlog of event IDs that later runs would have to discard.
MESSAGE_RELAY_RESULTS_DIR="$out/database" crash

record_depth before-sqs-crash
(
  export MESSAGE_RELAY_RESULTS_DIR="$out/sqs"
  export MESSAGERELAY_OUTBOX_TRANSPORT=sqs
  export MESSAGERELAY_OUTBOX_SQS_QUEUEURL=$queue_url
  export MESSAGERELAY_OUTBOX_SQS_REGION=$AWS_REGION
  # Short timeouts so messages interrupted by a SIGKILL come back within the 45 s drain window.
  export MESSAGERELAY_OUTBOX_SQS_VISIBILITYTIMEOUT=5s
  export MESSAGERELAY_OUTBOX_SQS_PUBLISHEDSTALETIMEOUT=15s
  crash
)
record_depth after-sqs-crash

MESSAGE_RELAY_RESULTS_DIR="$out/database" performance

record_depth before-sqs-performance
(
  export MESSAGE_RELAY_RESULTS_DIR="$out/sqs"
  export MESSAGERELAY_OUTBOX_TRANSPORT=sqs
  export MESSAGERELAY_OUTBOX_SQS_QUEUEURL=$queue_url
  export MESSAGERELAY_OUTBOX_SQS_REGION=$AWS_REGION
  performance
)
record_depth after-sqs-performance
