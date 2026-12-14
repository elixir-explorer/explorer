#!/bin/bash
# This script is responsible for starting AWS Emulator, a local emulator of
# the AWS APIs, for the cloud integration tests.
# See: https://docs.aws.amazon.com/emulator/latest/userguide/what-is-service.html
#
# Along with the service, it creates a bucket and store a parquet
# file there.
#
# This script requires the aws-emulator, socat and the aws-cli installed.
#
# The emulator only serves HTTPS, with a certificate that it signs itself on
# each run. Erlang's :ssl refuses such a certificate even when it is trusted,
# so the tests reach the emulator through a plain HTTP relay at port 4566,
# which checks the emulator's certificate on their behalf.

# Exit in the first error.
set -e

# The port of the emulator itself, and the one of the relay used by the tests.
EMULATOR_PORT=4567
PORT=4566

export AWS_DEFAULT_REGION="us-east-1"
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
export AWS_ENDPOINT="http://localhost:$PORT"

# The emulator writes its certificate here when it starts.
CA_FILE="$HOME/.aws/emulator/$EMULATOR_PORT/ca.pem"

# Dir discovery
SCRIPT_PATH="${BASH_SOURCE:-$0}"
ABS_SCRIPT_PATH="$(realpath "${SCRIPT_PATH}")"

# The parquet is in the same directory of this script.
FILE_PATH="$(dirname "${ABS_SCRIPT_PATH}")/wine.parquet"

if ! command -v aws-emulator &> /dev/null;
then
  echo "The aws-emulator command was not found. Please install AWS Emulator."
  echo "See: https://docs.aws.amazon.com/emulator/latest/userguide/getting-started.html"
  exit 1
fi

if ! command -v socat &> /dev/null;
then
  echo "The socat command was not found. Please install socat."
  exit 1
fi

if ! command -v aws &> /dev/null;
then
  echo "The aws command was not found. Please install the aws-cli."
  echo "See: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html"
  exit 1
fi

# Start the emulator in the background:
#
#   * `-a off` accepts requests signed with any credentials, like the
#     "test" ones above, instead of only the keys it generates on each run.
#   * `-t off` turns off its usage telemetry, which is on by default.
#
setsid nohup aws-emulator -p "$EMULATOR_PORT" -a off -t off \
  > /tmp/aws-emulator.log 2>&1 < /dev/null &

echo "waiting for the emulator to be ready.."
for _ in $(seq 1 60); do
  if [ -f "$CA_FILE" ] && curl -sf --cacert "$CA_FILE" \
    "https://localhost:$EMULATOR_PORT/__admin/health" > /dev/null; then
    break
  fi

  sleep 1
done

# Start the relay from plain HTTP to the emulator's HTTPS.
setsid nohup socat "TCP-LISTEN:$PORT,bind=127.0.0.1,reuseaddr,fork" \
  "OPENSSL:localhost:$EMULATOR_PORT,cafile=$CA_FILE" \
  > /tmp/aws-emulator-relay.log 2>&1 < /dev/null &

echo "waiting for the relay to be ready.."
for _ in $(seq 1 30); do
  if aws --endpoint-url="$AWS_ENDPOINT" s3api list-buckets &> /dev/null; then
    break
  fi

  sleep 1
done

echo "creating bucket"
# Create the bucket and copy the file to there.
aws --endpoint-url="$AWS_ENDPOINT" s3 mb s3://test-bucket

echo "uploading file"
aws --endpoint-url="$AWS_ENDPOINT" s3 cp "$FILE_PATH" s3://test-bucket/wine.parquet
