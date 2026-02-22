# ==============================================================================
# Heartbeat Monitoring Pipeline Makefile
# ==============================================================================

.PHONY: help start stop clean logs test

# Default target when just running 'make'
help:
	@echo "Available commands:"
	@echo "  make start    - Build and start all Docker containers in the background"
	@echo "  make stop     - Stop all running Docker containers gracefully"
	@echo "  make clean    - Stop containers and WIPE the PostgreSQL data volume"
	@echo "  make logs     - Follow the Kafka consumer python logs in real-time"
	@echo "  make test     - Run the pytest unit test suite locally"

# Ensure .env exists before starting
.env:
	@if [ ! -f .env ]; then \
		echo "No .env file found. Creating from .env.example..."; \
		cp .env.example .env; \
	fi

start: .env
	@echo "Starting the pipeline..."
	docker-compose up -d --build
	@echo ""
	@echo "Pipeline is running!"
	@echo "Access Grafana: http://localhost:3000 (admin/admin)"

stop:
	@echo "Stopping the pipeline..."
	docker-compose down

clean:
	@echo "Wiping database and stopping containers..."
	docker-compose down -v
	@echo "Clean complete. All data has been erased."

logs:
	docker-compose logs -f consumer

test:
	@echo "Running unit tests..."
	pytest tests/test_pipeline.py -v
