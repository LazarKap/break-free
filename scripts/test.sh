#!/bin/bash

# Clean Testing Script - Step by Step Demo
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

echo "=== BREAK-FREE OUTBOX PATTERN DEMO ==="
echo ""

# Step 1: Clean slate
echo "Step 1: Cleaning up any existing containers..."
docker-compose down -v
sleep 2

# Step 2: Start infrastructure
echo ""
echo "Step 2: Starting PostgreSQL and Kafka infrastructure..."
docker-compose up -d
echo "Waiting for services to be ready..."
sleep 15

# Step 3: Create Kafka topics
echo ""
echo "Step 3: Creating Kafka topics..."
docker exec $(docker-compose ps -q kafka) kafka-topics --create --topic user-events --bootstrap-server localhost:29092 --partitions 1 --replication-factor 1 2>/dev/null
docker exec $(docker-compose ps -q kafka) kafka-topics --create --topic order-events --bootstrap-server localhost:29092 --partitions 1 --replication-factor 1 2>/dev/null

# Step 4: Build application
echo ""
echo "Step 4: Building break-free application..."
go build -o break-free ./cmd/break-free

echo ""
echo "Opening colored terminals for testing..."

# Open terminal for PostgreSQL operations
if command -v gnome-terminal &> /dev/null; then
    gnome-terminal --title="PostgreSQL Client" -- bash -c "cd \"$PROJECT_DIR\"; clear; echo -e '\033[42;37m                                          \033[0m'; echo -e '\033[42;37m            POSTGRESQL TERMINAL            \033[0m'; echo -e '\033[42;37m                                          \033[0m'; echo ''; echo 'Current directory:'; pwd; echo ''; echo 'If not in project root, run: cd $PROJECT_DIR'; echo ''; bash"
elif command -v osascript &> /dev/null; then
    osascript -e "tell application \"Terminal\"
        set newTab to do script \"cd \\\"$PROJECT_DIR\\\"; clear; echo -e \\\"\\\\033[42;37m                                          \\\\033[0m\\\"; echo -e \\\"\\\\033[42;37m            POSTGRESQL TERMINAL            \\\\033[0m\\\"; echo -e \\\"\\\\033[42;37m                                          \\\\033[0m\\\"; echo ''; echo 'Current directory:'; pwd; echo ''; echo 'If not in project root, run: cd $PROJECT_DIR'; echo ''; bash\"
        tell newTab
            set background color to {8000, 45000, 8000}
            set cursor color to {65535, 65535, 65535}
        end tell
    end tell"
fi

# Open terminal for break-free service
if command -v gnome-terminal &> /dev/null; then
    gnome-terminal --title="Break-Free Service" -- bash -c "cd \"$PROJECT_DIR\"; clear; echo -e '\033[44;37m                                          \033[0m'; echo -e '\033[44;37m         BREAK-FREE SERVICE TERMINAL       \033[0m'; echo -e '\033[44;37m                                          \033[0m'; echo ''; echo 'Current directory:'; pwd; echo ''; echo 'If not in project root, run: cd $PROJECT_DIR'; echo ''; bash"
elif command -v osascript &> /dev/null; then
    osascript -e "tell application \"Terminal\"
        set newTab to do script \"cd \\\"$PROJECT_DIR\\\"; clear; echo -e \\\"\\\\033[44;37m                                          \\\\033[0m\\\"; echo -e \\\"\\\\033[44;37m         BREAK-FREE SERVICE TERMINAL       \\\\033[0m\\\"; echo -e \\\"\\\\033[44;37m                                          \\\\033[0m\\\"; echo ''; echo 'Current directory:'; pwd; echo ''; echo 'If not in project root, run: cd $PROJECT_DIR'; echo ''; bash\"
        tell newTab
            set background color to {8000, 8000, 45000}
            set cursor color to {65535, 65535, 65535}
        end tell
    end tell"
fi

# Open terminal for Kafka consumer
if command -v gnome-terminal &> /dev/null; then
    gnome-terminal --title="Kafka Consumer" -- bash -c "cd \"$PROJECT_DIR\"; clear; echo -e '\033[43;30m                                          \033[0m'; echo -e '\033[43;30m          KAFKA CONSUMER TERMINAL          \033[0m'; echo -e '\033[43;30m                                          \033[0m'; echo ''; echo 'Current directory:'; pwd; echo ''; echo 'If not in project root, run: cd $PROJECT_DIR'; echo ''; bash"
elif command -v osascript &> /dev/null; then
    osascript -e "tell application \"Terminal\"
        set newTab to do script \"cd \\\"$PROJECT_DIR\\\"; clear; echo -e \\\"\\\\033[43;30m                                          \\\\033[0m\\\"; echo -e \\\"\\\\033[43;30m          KAFKA CONSUMER TERMINAL          \\\\033[0m\\\"; echo -e \\\"\\\\033[43;30m                                          \\\\033[0m\\\"; echo ''; echo 'Current directory:'; pwd; echo ''; echo 'If not in project root, run: cd $PROJECT_DIR'; echo ''; bash\"
        tell newTab
            set background color to {45000, 45000, 8000}
            set cursor color to {0, 0, 0}
        end tell
    end tell"
fi

echo ""
echo "=== INFRASTRUCTURE READY - COLORED TERMINALS OPENED ==="
echo ""
echo "Follow these steps in the colored terminals:"
echo ""
echo "STEP A: Start Kafka consumer (YELLOW terminal):"
echo "  ./scripts/kafka-monitor.sh user-events"
echo ""
echo "STEP B: Start outbox service (BLUE terminal):"
echo "  ./break-free -kafka-brokers localhost:9092 -db-name testdb -db-user testuser -db-pass testpass -db-port 5433"
echo "  (Service will create the outbox table automatically)"
echo "  (Go executable has to be built first)"
echo ""
echo "STEP C: Insert test data and watch the magic (GREEN terminal):"
echo "  docker exec -i break-free-postgres-1 psql -U testuser -d testdb < examples/example.sql"
echo ""
echo "STEP D: Check what happened (GREEN terminal):"
echo "  docker exec -it break-free-postgres-1 psql -U testuser -d testdb -c \"SELECT id, topic, processed FROM break_free_outbox;\""
echo ""
echo "What the 'processed' column means:"
echo "  - FALSE (f): Message waiting to be sent to Kafka"
echo "  - TRUE (t): Message successfully sent to Kafka"
echo ""