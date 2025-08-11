# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Common Development Commands

### Running the Application
```bash
# Start the backend server
cd backend && python app.py

# Or with uvicorn directly for development
cd backend && uvicorn app:app --reload --port 8000
```

### Testing
```bash
# Run all tests
cd backend && pytest tests/

# Run with coverage
cd backend && pytest --cov=. tests/
```

### Code Quality
```bash
# Format Python code
black backend/

# Lint Python code
flake8 backend/

# Type checking (if mypy is installed)
mypy backend/
```

### Dependencies
```bash
# Install backend dependencies
pip install -r backend/requirements.txt

# Update dependencies
pip freeze > backend/requirements.txt
```

## Architecture Overview

This is a WebSocket-based real-time data streaming application with a layered architecture:

### Data Flow
1. **Binance WebSocket API** → **Python Backend** → **Browser Frontend**
2. The backend maintains a persistent WebSocket connection to Binance
3. Frontend clients connect to the backend via WebSocket
4. Backend acts as a proxy, managing subscriptions and broadcasting data

### Key Components

#### Backend (Python/FastAPI)
- **app.py**: FastAPI application with WebSocket endpoints and REST API
- **binance_client.py**: Manages WebSocket connection to Binance with reconnection logic
- **stream_manager.py**: Handles stream subscriptions and data buffering
- **models.py**: Pydantic models for type validation

The backend uses asyncio for concurrent operations and maintains connection state, handles rate limiting (5 msg/sec), and manages up to 1024 simultaneous streams.

#### Frontend (JavaScript)
- **websocket.js**: WebSocket client class with reconnection and message queuing
- **ui.js**: UI state management and DOM manipulation
- **app.js**: Application initialization and event coordination

### WebSocket Protocol

Frontend → Backend messages:
```json
{
  "action": "subscribe|unsubscribe|list_subscriptions|custom_request",
  "subscriptions": [...],  // for subscribe
  "streams": [...],         // for unsubscribe
  "request": {...}          // for custom_request
}
```

Backend → Frontend messages:
```json
{
  "type": "stream_data|status|subscription|error",
  "data": {...}
}
```

### Stream Management

Streams follow the pattern: `{symbol}@{streamType}[_{interval}]`
- Example: `btcusdt@trade`, `ethusdt@kline_1m`
- All symbols must be lowercase
- Kline streams require an interval parameter

### Rate Limiting & Connection Management
- Backend enforces 5 messages/second to Binance
- Automatic reconnection with exponential backoff
- Ping/pong every 20 seconds to maintain connection
- Maximum 1024 streams per connection

### Data Storage
- In-memory circular buffer (deque) with configurable size
- Default: 1000 data points per stream
- No persistence between sessions

## Important Notes

- Always check WebSocket connection state before sending messages
- Handle reconnection gracefully in both backend and frontend
- Validate stream names and symbols (must be lowercase)
- Monitor rate limits to avoid connection drops
- Test with small data sets first before subscribing to many streams