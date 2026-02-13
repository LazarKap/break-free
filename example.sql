-- Example: Insert a message into the outbox table
-- This will be automatically picked up by the service and sent to Kafka

INSERT INTO break_free_outbox (payload, topic, key, headers) 
VALUES (
    '{"user_id": 123, "action": "user_created", "timestamp": "2024-01-15T10:30:00Z"}',
    'user-events',
    'user_123',
    '{"source": "user-service", "version": "1.0"}'
);

-- Insert another message without key or headers
INSERT INTO break_free_outbox (payload, topic) 
VALUES (
    '{"order_id": 456, "status": "pending"}',
    'order-events'
);

-- Check unprocessed messages
SELECT * FROM break_free_outbox WHERE processed = false ORDER BY created_at;