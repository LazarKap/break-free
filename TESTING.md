# Break-Free Testing Guide

## Prerequisites
- Docker and Docker Compose installed
- Go 1.21+ installed

## Quick Start

```bash
# Navigate to project directory
cd /path/to/your/break-free

# Run automated setup (cleans, builds, starts everything)
./scripts/test.sh
```

The script automatically:
1. Cleans up any existing containers
2. Starts PostgreSQL and Kafka infrastructure
3. Creates Kafka topics (user-events, order-events)
4. Builds the break-free application
5. Opens 3 colored terminals ready for testing

## Terminal Layout

After running `./test.sh`, you'll have 3 terminals with colored headers:

### GREEN Terminal - PostgreSQL Operations
- Large "POSTGRESQL TERMINAL" header with green background
- Already in project directory
- Used for inserting test data and checking results

### BLUE Terminal - Break-Free Service
- Large "BREAK-FREE SERVICE TERMINAL" header with blue background  
- Already in project directory
- Used for running the outbox service

### YELLOW Terminal - Kafka Consumer
- Large "KAFKA CONSUMER TERMINAL" header with yellow background
- Already in project directory
- Used for monitoring Kafka messages

## Testing Workflow

Follow these steps in the colored terminals:

### Step A: Start Kafka Consumer (YELLOW Terminal)
```bash
./kafka-monitor.sh user-events
```

Expected Output:
```
Monitoring Kafka messages on topic: user-events
Waiting for messages...
----------------------------------------
```

### Step B: Start Outbox Service (BLUE Terminal)
```bash
./break-free -kafka-brokers localhost:9092 -db-name testdb -db-user testuser -db-pass testpass
```

Expected Output:
```
Starting outbox service...
Creating outbox table...
Outbox table created successfully
Service ready - monitoring outbox table every 5 seconds
```

### Step C: Insert Test Data (GREEN Terminal)
```bash
# Load example data
docker exec -i break-free-postgres-1 psql -U testuser -d testdb < example.sql
```

Or insert manually:
```bash
# Connect to database
docker exec -it break-free-postgres-1 psql -U testuser -d testdb

# Insert test message
INSERT INTO break_free_outbox (payload, topic, key) 
VALUES ('{"user_id": 456, "action": "test"}', 'user-events', 'test-key');

# Exit database
\q
```

### Step D: Observe the Magic

You should see:

1. **BLUE Terminal** (Service logs):
   ```
   Successfully published event 1 to topic user-events
   ```

2. **YELLOW Terminal** (Kafka consumer):
   ```
   {"user_id": 456, "action": "test"}
   ```

### Step E: Check Processing Status (GREEN Terminal)
```bash
# Check outbox table status
docker exec -it break-free-postgres-1 psql -U testuser -d testdb -c "SELECT id, topic, processed FROM break_free_outbox;"
```

Expected Output:
```
 id |    topic     | processed 
----+--------------+-----------
  1 | user-events  | t
(1 row)
```

## Understanding the Results

### Processed Column Values
- **f** (false): Message waiting to be sent to Kafka
- **t** (true): Message successfully sent to Kafka

### Service Behavior
- Polls database every 5 seconds for unprocessed events
- Publishes messages to specified Kafka topics
- Marks events as processed after successful delivery
- Handles retry logic for failed deliveries

## PostgreSQL Commands Reference

While connected to the database:

```sql
-- Show all tables
\dt

-- Show table structure
\d break_free_outbox

-- View all outbox records
SELECT * FROM break_free_outbox;

-- View only unprocessed records
SELECT * FROM break_free_outbox WHERE processed = false;

-- Check processing status
SELECT topic, COUNT(*) as total, 
       COUNT(CASE WHEN processed THEN 1 END) as processed,
       COUNT(CASE WHEN NOT processed THEN 1 END) as pending
FROM break_free_outbox GROUP BY topic;

-- Exit PostgreSQL
\q
```

## Advanced Testing

### Test Multiple Topics
```sql
INSERT INTO break_free_outbox (payload, topic) VALUES 
('{"order_id": 123}', 'order-events'),
('{"user_id": 789}', 'user-events'),
('{"notification": "test"}', 'user-events');
```

### Monitor Different Topics
```bash
# In additional terminal windows
./kafka-monitor.sh order-events
./kafka-monitor.sh user-events
```

### Test Error Scenarios
```bash
# Stop Kafka temporarily
docker stop break-free-kafka-1

# Insert data (will be queued)
# Restart Kafka and watch messages flow
docker start break-free-kafka-1
```

## Troubleshooting

### Service Won't Start
```bash
# Check container status
docker-compose ps

# Check database connectivity
docker exec -it break-free-postgres-1 psql -U testuser -d testdb -c "SELECT 1;"

# Check service logs
# Look at BLUE terminal output
```

### No Messages in Kafka
```bash
# Check if topics exist
docker exec break-free-kafka-1 kafka-topics --list --bootstrap-server localhost:29092

# Verify outbox table has data
docker exec -it break-free-postgres-1 psql -U testuser -d testdb -c "SELECT * FROM break_free_outbox WHERE processed = false;"
```

### Database Connection Issues
```bash
# Check PostgreSQL logs
docker-compose logs postgres

# Verify database is ready
docker exec -it break-free-postgres-1 pg_isready -U testuser -d testdb
```

## Cleanup

```bash
# Stop all services
docker-compose down

# Remove all data (fresh start)
docker-compose down -v
```

## Success Criteria

- Service starts without errors and creates outbox table
- Kafka consumer shows "Waiting for messages..."
- Data inserted into outbox table appears in Kafka consumer
- Database records marked as processed (t) after delivery
- Service handles multiple topics correctly
- System recovers gracefully from Kafka downtime