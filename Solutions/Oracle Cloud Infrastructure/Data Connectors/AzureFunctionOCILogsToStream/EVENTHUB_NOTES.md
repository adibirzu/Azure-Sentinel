# Event Hub Implementation Notes

## Azure Functions Event Hub Trigger

The main implementation uses Azure Functions Event Hub trigger binding, which automatically handles Event Hub consumption. This is the recommended approach for Azure Functions.

### How It Works

1. **Trigger Binding**: The `function.json` defines an `eventHubTrigger` binding
2. **Automatic Consumption**: Azure Functions runtime automatically consumes events from Event Hub
3. **Event Delivery**: Events are delivered to the function as `func.EventHubEvent` objects (single or list)
4. **Checkpointing**: Azure Functions handles checkpointing automatically

### Benefits

- No manual Event Hub client management
- Automatic scaling and load balancing
- Built-in checkpoint management
- Efficient batch processing
- No need to manage consumer groups manually

## EventHubConsumerClient Module

The `eventhub_reader.py` module provides an alternative implementation using `EventHubConsumerClient` directly. This is useful for:

- **Testing**: Standalone testing outside Azure Functions
- **Alternative Scenarios**: When you need more control over consumption
- **Development**: Local development and debugging

### Implementation Details

The module follows the Azure Event Hubs Python SDK patterns:

1. **Batch Consumption**: Uses `receive()` with `on_event_batch` callback for efficient batch processing
2. **Checkpointing**: Manually updates checkpoints after processing batches
3. **Error Handling**: Implements proper error handling with `on_error` callback
4. **Authentication**: Supports both connection string and managed identity

### Reference Documentation

- [Azure Event Hubs Python SDK](https://learn.microsoft.com/en-us/python/api/overview/azure/eventhub-readme?view=azure-python)
- [Consume Events in Batches](https://learn.microsoft.com/en-us/python/api/overview/azure/eventhub-readme?view=azure-python#consume-events-from-an-event-hub-in-batches)

## When to Use Which Approach

### Use Azure Functions Trigger (Current Implementation)
- ✅ Production Azure Functions
- ✅ Automatic scaling needed
- ✅ Standard Event Hub consumption patterns
- ✅ Want minimal code complexity

### Use EventHubConsumerClient Module
- ✅ Testing and development
- ✅ Need custom consumption logic
- ✅ Standalone Python applications
- ✅ Need fine-grained control over checkpoints

## Code Structure

```
main.py
├── Uses Azure Functions Event Hub trigger binding
├── Receives events automatically from Event Hub
└── Processes and sends to OCI Streaming

eventhub_reader.py
├── Alternative implementation using EventHubConsumerClient
├── Useful for testing and alternative scenarios
└── Not used in main.py (but available if needed)
```

