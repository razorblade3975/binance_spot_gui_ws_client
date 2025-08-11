# Binance Spot WebSocket GUI Client

A real-time web-based GUI client for interacting with Binance Spot WebSocket Streams. This application provides a user-friendly interface to subscribe to various market data streams, send custom requests, and visualize real-time cryptocurrency market data.

## Features

- **Real-time WebSocket Connection**: Maintains persistent connection to Binance Spot WebSocket API
- **Multiple Stream Types**: Support for trade, kline, ticker, depth, and other stream types
- **Stream Management**: Easy subscription/unsubscription interface
- **Custom Request Console**: Send custom JSON requests to Binance WebSocket
- **Real-time Data Display**: Live updating table with filtering capabilities
- **Data Export**: Export stream data in JSON format
- **Connection Monitoring**: Track connection status, message rate, and uptime
- **Dark/Light Theme**: Toggle between themes for comfortable viewing
- **Request History**: Track all requests and responses
- **Automatic Reconnection**: Built-in reconnection logic with exponential backoff
- **Rate Limiting**: Enforces 5 messages/second to comply with Binance API limits

## Architecture

The application uses a Python FastAPI backend that manages the WebSocket connection to Binance, and a web frontend for the user interface:

- **Backend**: Python FastAPI server that handles Binance WebSocket connection
- **Frontend**: HTML/JavaScript interface that connects to the backend via WebSocket
- **Data Flow**: Frontend ↔ Backend (WebSocket) ↔ Binance (WebSocket)

## Getting Started

### Prerequisites

- Python 3.8 or higher
- pip (Python package manager)
- Modern web browser (Chrome, Firefox, Safari, Edge)

### Quick Start

1. **Clone the repository:**
```bash
git clone <repository-url>
cd binance_spot_gui_ws_client
```

2. **Install Python dependencies:**
```bash
pip install -r backend/requirements.txt
```

3. **Start the backend server:**
```bash
cd backend
python app.py
```

The server will start on `http://localhost:8000`

4. **Open the web interface:**

Open your browser and navigate to:
```
http://localhost:8000
```

The interface will automatically connect to the backend WebSocket server.

### Development Mode

For development with auto-reload:
```bash
cd backend
uvicorn app:app --reload --port 8000
```

## Usage

### Basic Usage

1. **Connect to a Stream:**
   - Enter a trading symbol (e.g., "btcusdt") in the Symbol field
   - Select the stream type from the dropdown
   - For Kline streams, select the interval (1m, 5m, 15m, etc.)
   - Click "Subscribe" to start receiving data

2. **Monitor Data:**
   - View real-time data in the main display table
   - Check connection status in the statistics panel
   - Monitor message rate and active streams

3. **Manage Subscriptions:**
   - View active subscriptions in the control panel
   - Click "Unsubscribe" to stop receiving data from specific streams
   - Use "Clear All" to unsubscribe from all streams

### Stream Format

Streams follow the pattern: `{symbol}@{streamType}[_{interval}]`

**Examples:**
- Trade stream: `btcusdt@trade`
- Kline stream: `ethusdt@kline_1m`
- Depth stream: `bnbusdt@depth`
- Ticker stream: `adausdt@ticker`

**Important:** All symbols must be lowercase.

### Available Stream Types

- **trade**: Real-time trade data
- **aggTrade**: Aggregated trade data
- **kline_{interval}**: OHLCV candlestick data
  - Intervals: 1s, 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 8h, 12h, 1d, 3d, 1w, 1M
- **miniTicker**: 24hr rolling window mini-ticker statistics
- **ticker**: 24hr rolling window ticker statistics
- **bookTicker**: Best bid/ask price and quantity
- **depth**: Order book depth updates
- **depth@{levels}**: Partial book depth (5, 10, or 20 levels)

### Custom Requests

Use the Request Console to send custom JSON requests to Binance:

```json
{
  "method": "SUBSCRIBE",
  "params": ["btcusdt@trade", "ethusdt@kline_1m"],
  "id": 1
}
```

**Common request methods:**
- `SUBSCRIBE`: Subscribe to streams
- `UNSUBSCRIBE`: Unsubscribe from streams
- `LIST_SUBSCRIPTIONS`: Get list of active subscriptions
- `SET_PROPERTY`: Set connection properties

### Data Management

- **Pause/Resume**: Temporarily pause data display without disconnecting
- **Clear**: Clear the displayed data table
- **Export**: Download stream data as JSON file
- **Filter**: Filter displayed data by specific stream
- **Search**: Search within the data table

## API Endpoints

### REST Endpoints

- `GET /api/status` - Get connection status
- `GET /api/streams` - Get active streams and statistics
- `GET /api/stream/{stream_name}/data` - Get historical data for a stream
- `POST /api/stream/{stream_name}/export` - Export stream data

### WebSocket Endpoint

- `ws://localhost:8000/ws` - WebSocket connection for real-time communication

## Configuration

### Connection Settings

- **WebSocket URL**: `wss://stream.binance.com:9443/ws`
- **Ping Interval**: 20 seconds (keeps connection alive)
- **Reconnection**: Automatic with exponential backoff (1s, 2s, 4s, up to 30s)

### Rate Limits

- **Message Rate**: Maximum 5 messages per second to Binance
- **Stream Limit**: Maximum 1024 streams per connection
- **Connection Limit**: Single connection per instance

### Data Storage

- **Buffer Type**: In-memory circular buffer (deque)
- **Buffer Size**: 1000 data points per stream (configurable)
- **Persistence**: No data persistence between sessions
- **Memory Management**: Automatic cleanup of old data points

## Development

### Project Structure

```
binance_spot_gui_ws_client/
├── backend/
│   ├── app.py                 # FastAPI application
│   ├── binance_client.py      # Binance WebSocket client
│   ├── stream_manager.py      # Stream subscription manager
│   ├── models.py              # Data models
│   └── requirements.txt       # Python dependencies
├── frontend/
│   ├── index.html             # Main HTML file
│   ├── css/
│   │   └── styles.css         # Styling
│   └── js/
│       ├── app.js             # Main application logic
│       ├── websocket.js       # WebSocket client
│       └── ui.js              # UI management
└── README.md
```

### Running Tests

```bash
# Run all tests
cd backend
pytest tests/

# Run with coverage
pytest --cov=. tests/

# Run specific test file
pytest tests/test_binance_client.py
```

### Code Quality

```bash
# Format code with Black
black backend/

# Lint with Flake8
flake8 backend/

# Type checking (if mypy is installed)
mypy backend/
```

## Troubleshooting

### Common Issues

#### Connection Issues
- **Backend not accessible**: Ensure the server is running on port 8000
- **Port already in use**: Kill existing process or use a different port
- **Firewall blocking**: Allow connections on port 8000
- **Network issues**: Check internet connectivity to Binance API

#### No Data Received
- **Invalid symbol**: Ensure symbols are lowercase (e.g., "btcusdt" not "BTCUSDT")
- **Wrong stream format**: Check stream name follows pattern `symbol@type`
- **Rate limit exceeded**: Wait a few seconds, reduces subscription rate
- **Stream not available**: Verify the stream exists for the symbol

#### WebSocket Disconnections
- **Idle timeout**: The application sends automatic pings every 20 seconds
- **Network interruption**: Automatic reconnection will attempt to restore connection
- **Server restart**: Refresh the browser page after backend restart

#### Performance Issues
- **Too many streams**: Reduce number of simultaneous subscriptions
- **Browser memory**: Clear data periodically or refresh the page
- **Large buffer size**: Consider reducing buffer size in configuration

### Debug Tips

1. **Check Browser Console**: Press F12 to open developer tools and check for errors
2. **Monitor Network Tab**: View WebSocket messages in browser network inspector
3. **Backend Logs**: Check terminal output where `app.py` is running
4. **Test with Single Stream**: Start with one stream to isolate issues

## Security Notes

- This application is for development/personal use
- No authentication is implemented
- Do not expose to public internet without proper security measures
- Never include API keys or sensitive data in requests

## License

MIT License

## Disclaimer

This tool is for educational and development purposes. Always follow Binance's Terms of Service and API usage guidelines. The authors are not responsible for any misuse or losses incurred while using this tool.