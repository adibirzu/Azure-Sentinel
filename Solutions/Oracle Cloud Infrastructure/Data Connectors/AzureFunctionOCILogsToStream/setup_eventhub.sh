#!/bin/bash
# Azure CLI Helper Script for Event Hub Setup
# This script helps set up Azure Event Hub for EntraID Audit logs

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}Azure Event Hub Setup for OCI Streaming${NC}"
echo "=========================================="

# Check if Azure CLI is installed
if ! command -v az &> /dev/null; then
    echo -e "${RED}Error: Azure CLI is not installed. Please install it first.${NC}"
    exit 1
fi

# Check if logged in
if ! az account show &> /dev/null; then
    echo -e "${YELLOW}Not logged in to Azure. Please log in...${NC}"
    az login
fi

# Get subscription info
SUBSCRIPTION_ID=$(az account show --query id -o tsv)
SUBSCRIPTION_NAME=$(az account show --query name -o tsv)
echo -e "${GREEN}Using subscription: ${SUBSCRIPTION_NAME} (${SUBSCRIPTION_ID})${NC}"

# Prompt for resource group
read -p "Enter resource group name (or press Enter to create new): " RESOURCE_GROUP
if [ -z "$RESOURCE_GROUP" ]; then
    read -p "Enter new resource group name: " RESOURCE_GROUP
    read -p "Enter location (e.g., westeurope): " LOCATION
    echo "Creating resource group: $RESOURCE_GROUP"
    az group create --name "$RESOURCE_GROUP" --location "$LOCATION"
fi

# Prompt for Event Hub namespace
read -p "Enter Event Hub namespace name (or press Enter to create new): " EVENTHUB_NAMESPACE
if [ -z "$EVENTHUB_NAMESPACE" ]; then
    EVENTHUB_NAMESPACE="sentinel-oci-eh-$(date +%s | tail -c 6)"
    read -p "Enter location for namespace (default: westeurope): " LOCATION
    LOCATION=${LOCATION:-westeurope}
    SKU=${SKU:-Standard}
    
    echo "Creating Event Hub namespace: $EVENTHUB_NAMESPACE"
    az eventhubs namespace create \
        --resource-group "$RESOURCE_GROUP" \
        --name "$EVENTHUB_NAMESPACE" \
        --location "$LOCATION" \
        --sku "$SKU"
fi

# Prompt for Event Hub name
read -p "Enter Event Hub name (default: entraidaudit): " EVENTHUB_NAME
EVENTHUB_NAME=${EVENTHUB_NAME:-entraidaudit}

# Check if Event Hub exists
if az eventhubs eventhub show --resource-group "$RESOURCE_GROUP" --namespace-name "$EVENTHUB_NAMESPACE" --name "$EVENTHUB_NAME" &> /dev/null; then
    echo -e "${YELLOW}Event Hub '$EVENTHUB_NAME' already exists.${NC}"
else
    echo "Creating Event Hub: $EVENTHUB_NAME"
    read -p "Enter partition count (default: 4): " PARTITION_COUNT
    PARTITION_COUNT=${PARTITION_COUNT:-4}
    read -p "Enter message retention in days (default: 1): " RETENTION_DAYS
    RETENTION_DAYS=${RETENTION_DAYS:-1}
    
    az eventhubs eventhub create \
        --resource-group "$RESOURCE_GROUP" \
        --namespace-name "$EVENTHUB_NAMESPACE" \
        --name "$EVENTHUB_NAME" \
        --partition-count "$PARTITION_COUNT" \
        --message-retention "$RETENTION_DAYS"
fi

# Get connection string
echo -e "${GREEN}Retrieving connection string...${NC}"
CONNECTION_STRING=$(az eventhubs namespace authorization-rule keys list \
    --resource-group "$RESOURCE_GROUP" \
    --namespace-name "$EVENTHUB_NAMESPACE" \
    --name "RootManageSharedAccessKey" \
    --query primaryConnectionString -o tsv)

# Get fully qualified namespace
FULLY_QUALIFIED_NAMESPACE="${EVENTHUB_NAMESPACE}.servicebus.windows.net"

echo ""
echo -e "${GREEN}=========================================="
echo "Event Hub Setup Complete!"
echo "==========================================${NC}"
echo ""
echo "Configuration Details:"
echo "  Resource Group: $RESOURCE_GROUP"
echo "  Event Hub Namespace: $EVENTHUB_NAMESPACE"
echo "  Event Hub Name: $EVENTHUB_NAME"
echo "  Fully Qualified Namespace: $FULLY_QUALIFIED_NAMESPACE"
echo ""
echo "Connection String (save this securely):"
echo "  $CONNECTION_STRING"
echo ""
echo "Environment Variables for Azure Function:"
echo "  EventHubConnectionString=$CONNECTION_STRING"
echo "  EventHubName=$EVENTHUB_NAME"
echo "  EventHubFullyQualifiedNamespace=$FULLY_QUALIFIED_NAMESPACE"
echo "  EventHubConsumerGroup=\$Default"
echo ""

# Ask if user wants to configure EntraID diagnostic settings
read -p "Do you want to configure EntraID Audit logs to send to this Event Hub? (y/n): " CONFIGURE_ENTRAID
if [ "$CONFIGURE_ENTRAID" = "y" ] || [ "$CONFIGURE_ENTRAID" = "Y" ]; then
    echo ""
    echo "To configure EntraID Audit logs:"
    echo "1. Go to Azure Portal > Microsoft Entra ID > Diagnostic settings"
    echo "2. Add diagnostic setting"
    echo "3. Select 'AuditLogs' category"
    echo "4. Select 'Stream to an event hub'"
    echo "5. Use the following details:"
    echo "   - Subscription: $SUBSCRIPTION_NAME"
    echo "   - Event Hub namespace: $EVENTHUB_NAMESPACE"
    echo "   - Event Hub name: $EVENTHUB_NAME"
    echo ""
fi

echo -e "${GREEN}Setup complete!${NC}"

