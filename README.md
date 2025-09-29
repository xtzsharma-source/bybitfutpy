# Bybit Futures Price Bot - Python Version

A production-ready Python application that fetches real-time cryptocurrency futures prices from Bybit exchange and stores them in Redis.

## Features

- 🚀 Real-time WebSocket connection to Bybit futures market
- 💾 Redis storage for price data with simple key-value structure
- 🔄 Automatic reconnection with exponential backoff
- 📝 Dynamic configuration with hot-reload support
- 🏥 Health check endpoints for monitoring
- 📊 Structured logging with structured logs
- 🛡️ Comprehensive error handling
- ⚡ Graceful shutdown handling

## Prerequisites

- Python >= 3.8
- Redis server
- pip or poetry

## Installation

1. Navigate to the Python bot directory:
```bash
cd /Users/xtz/claude/bybitfutpy
```

2. Create a virtual environment:
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. Install dependencies:
```bash
pip install -r requirements.txt
```

4. Create `.env` file from example:
```bash
cp .env.example .env
```

5. Configure your environment variables in `.env`:
```env
# Bybit WebSocket Configuration
BYBIT_WS_URL=wss://stream.bybit.com/v5/public/linear

# Redis Configuration
REDIS_HOST=localhost
REDIS_PORT=9091
REDIS_PASSWORD=
REDIS_DB=0

# Application Configuration
LOG_LEVEL=info
ENABLE_HEALTH_CHECK=false
HEALTH_CHECK_PORT=3000

# Reconnection Configuration
RECONNECT_INTERVAL_MS=5000
RECONNECT_MAX_ATTEMPTS=10
```

## Configuration

### Adding/Removing Coins

Edit the `config/coins.json` file to add or remove cryptocurrency pairs:

```json
{
  "coins": [
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "DOGEUSDT"
  ]
}
```

**Note:** 
- All coins must be USDT perpetual futures pairs
- Changes are automatically detected and applied without restart
- Invalid symbols are filtered out with warnings

## Usage

### Starting the Application

```bash
python -m src.main
```

### Alternative ways to run:

```bash
# Direct execution
python src/main.py

# With specific Python version
python3.8 -m src.main
```

### Console Output

The application displays real-time prices in the format:
```
BTC|67250.50|2024-09-09T15:30:25.123Z
ETH|2580.75|2024-09-09T15:30:25.456Z
SOL|142.30|2024-09-09T15:30:25.789Z
```

### Health Check Endpoints

When `ENABLE_HEALTH_CHECK=true`:

- **GET /health** - Basic health check
  ```bash
  curl http://localhost:3000/health
  ```

- **GET /status** - Detailed status with latest prices
  ```bash
  curl http://localhost:3000/status
  ```

## Redis Data Structure

### Key Patterns

1. **Latest Prices**: `bybit:{COIN}`
   - Example: `bybit:BTC`
   - Value: `"67250.50"`

### Querying Redis Data

Get latest price:
```bash
redis-cli -p 9091 GET bybit:BTC
```

Get all prices:
```bash
redis-cli -p 9091 MGET bybit:BTC bybit:ETH bybit:SOL bybit:BNB bybit:DOGE
```

## Project Structure

```
bybitfutpy/
├── src/
│   ├── __init__.py        # Package initialization
│   ├── main.py            # Main application entry point
│   ├── websocket_client.py # Bybit WebSocket client
│   ├── redis_manager.py   # Redis connection manager
│   ├── health_server.py   # Health check server
│   └── utils.py           # Utility functions and logger
├── config/
│   └── coins.json         # Configurable coin list
├── requirements.txt       # Python dependencies
├── .env.example           # Environment variables template
├── .env                   # Environment variables (create from .env.example)
├── .gitignore            # Git ignore file
└── README.md             # Documentation
```

## Python Dependencies

- `websockets` - WebSocket client library
- `redis` - Redis database client
- `python-dotenv` - Environment variable management
- `aiohttp` - HTTP server for health checks
- `watchdog` - File system monitoring
- `structlog` - Structured logging

## Architecture

### Components

1. **WebSocket Client** (`websocket_client.py`)
   - Manages Bybit WebSocket connection
   - Handles subscriptions and message parsing
   - Implements reconnection logic with exponential backoff
   - Maintains ping-pong heartbeat

2. **Redis Manager** (`redis_manager.py`)
   - Handles Redis connection and operations
   - Stores latest price data with simple key-value structure
   - Async Redis operations with connection pooling

3. **Health Check Server** (`health_server.py`)
   - Provides HTTP endpoints for monitoring
   - Reports WebSocket and Redis connection status
   - Returns latest prices and system metrics

4. **Configuration Watcher**
   - Monitors `coins.json` for changes
   - Hot-reloads configuration without restart
   - Validates coin symbols before subscribing

## Error Handling

- **WebSocket Disconnections**: Automatic reconnection with exponential backoff
- **Redis Connection Failures**: Graceful degradation with logging
- **Invalid Data**: Validation and filtering with detailed logging
- **Configuration Errors**: Validation with fallback to last known good config
- **System Signals**: Graceful shutdown on SIGINT, SIGTERM

## Logging

The application uses structured logging with `structlog`:

- **Levels**: error, warn, info, debug
- **Format**: JSON structured logs with timestamps
- **Configuration**: Set `LOG_LEVEL` in `.env`

## Performance Considerations

- **Async Architecture**: Full async/await support for concurrent operations
- **Connection Pooling**: Redis connection pooling for efficiency
- **Memory Management**: Efficient JSON parsing and data handling
- **Graceful Shutdown**: Proper cleanup of resources

## Running in Production

### Using systemd (Linux)

Create a service file `/etc/systemd/system/bybit-bot-python.service`:
```ini
[Unit]
Description=Bybit Futures Price Bot (Python)
After=network.target

[Service]
Type=simple
User=your-user
WorkingDirectory=/path/to/bybitfutpy
ExecStart=/path/to/bybitfutpy/venv/bin/python -m src.main
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Enable and start:
```bash
sudo systemctl enable bybit-bot-python
sudo systemctl start bybit-bot-python
```

### Using Docker

Create a `Dockerfile`:
```dockerfile
FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .
CMD ["python", "-m", "src.main"]
```

## Troubleshooting

### WebSocket Connection Issues

1. Check network connectivity to Bybit servers
2. Verify WebSocket URL in `.env`
3. Check logs for specific error messages
4. Ensure firewall allows WebSocket connections

### Redis Connection Issues

1. Verify Redis server is running:
   ```bash
   redis-cli -p 9091 ping
   ```
2. Check Redis configuration in `.env`
3. Verify Redis authentication if password is set
4. Check Redis memory usage and available space

### Python Environment Issues

1. Ensure Python >= 3.8 is installed
2. Verify virtual environment is activated
3. Check all dependencies are installed:
   ```bash
   pip list
   ```
4. Verify import paths are correct

### Missing Price Updates

1. Check if coins are correctly listed in `config/coins.json`
2. Verify coin symbols are valid USDT pairs
3. Check WebSocket subscription status via logs
4. Review logs for subscription errors

## Development

### Running Tests

```bash
# Install test dependencies
pip install pytest pytest-asyncio

# Run tests (when available)
pytest
```

### Code Style

The project follows Python best practices:
- Type hints for better code documentation
- Async/await for concurrent operations
- Structured logging for production monitoring
- Error handling with proper exception types

### Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## Differences from JavaScript Version

- **Language**: Python instead of JavaScript/Node.js
- **Async Framework**: asyncio instead of Node.js event loop
- **WebSocket Library**: `websockets` instead of `ws`
- **Redis Client**: `redis-py` instead of `redis` (Node.js)
- **HTTP Server**: `aiohttp` instead of Node.js `http`
- **Logging**: `structlog` instead of `winston`
- **File Watching**: `watchdog` instead of `chokidar`

## Security Considerations

- Never commit `.env` file with sensitive credentials
- Use strong Redis passwords in production
- Consider TLS for Redis connections in production
- Regularly update dependencies for security patches
- Use virtual environments to isolate dependencies

## License

MIT

## Support

For issues, questions, or contributions, please open an issue in the repository.