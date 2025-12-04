#!/bin/bash
# Script to get OCI Kafka bootstrap servers using OCI CLI

set -e

echo "OCI Kafka Bootstrap Servers"
echo "=========================="
echo ""

# Check if OCI CLI is installed
if ! command -v oci &> /dev/null; then
    echo "Error: OCI CLI is not installed."
    echo "Install it from: https://docs.oracle.com/en-us/iaas/Content/API/SDKDocs/cliinstall.htm"
    exit 1
fi

# Get stream pool OCID from user
read -p "Enter Stream Pool OCID: " STREAM_POOL_OCID

if [ -z "$STREAM_POOL_OCID" ]; then
    echo "Error: Stream Pool OCID is required"
    exit 1
fi

echo ""
echo "Fetching Stream Pool information..."

# Get stream pool details
STREAM_POOL_INFO=$(oci streaming stream-pool get --stream-pool-id "$STREAM_POOL_OCID" 2>/dev/null)

if [ $? -ne 0 ]; then
    echo "Error: Failed to get Stream Pool information. Please check:"
    echo "  1. OCI CLI is configured correctly"
    echo "  2. Stream Pool OCID is correct"
    echo "  3. You have permissions to access the Stream Pool"
    exit 1
fi

# Extract information
STREAM_POOL_NAME=$(echo "$STREAM_POOL_INFO" | jq -r '.data.name // empty')
REGION=$(echo "$STREAM_POOL_INFO" | jq -r '.data."lifecycle-state" // empty' | head -c 2)
FULL_REGION=$(echo "$STREAM_POOL_INFO" | jq -r '.data."lifecycle-state" // empty')

# Try to get region from OCID if not found
if [ -z "$FULL_REGION" ]; then
    # Extract region from OCID (format: oc1.region-1)
    REGION_MATCH=$(echo "$STREAM_POOL_OCID" | grep -oP 'oc1\.\K[^.]*')
    if [ ! -z "$REGION_MATCH" ]; then
        FULL_REGION="$REGION_MATCH"
    fi
fi

# Construct bootstrap server
# Format: <stream-pool-name>.streaming.<region>.oci.oraclecloud.com:9092
if [ ! -z "$STREAM_POOL_NAME" ] && [ ! -z "$FULL_REGION" ]; then
    BOOTSTRAP_SERVER="${STREAM_POOL_NAME}.streaming.${FULL_REGION}.oci.oraclecloud.com:9092"
    echo ""
    echo "Bootstrap Server:"
    echo "  $BOOTSTRAP_SERVER"
    echo ""
    echo "Use this value for OCIKafkaBootstrapServers environment variable"
else
    echo ""
    echo "Could not automatically determine bootstrap server."
    echo "Please get it manually from OCI Console:"
    echo "  1. Go to Analytics & AI > Messaging > Streaming"
    echo "  2. Select your Stream Pool"
    echo "  3. Go to 'Kafka Connection Settings' tab"
    echo "  4. Copy the 'Bootstrap Servers' value"
    echo ""
    echo "Format: <stream-pool-name>.streaming.<region>.oci.oraclecloud.com:9092"
fi

echo ""
echo "Your OCI Configuration:"
echo "  Username: oci4cca/<user-email>/$STREAM_POOL_OCID"
echo "  Password: Your OCI authentication token"
echo "  Topic: Your stream name (not stream pool name)"
echo ""

