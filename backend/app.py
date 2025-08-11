import asyncio
import json
import logging
import os
from typing import Dict, Set
from datetime import datetime
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse
import uvicorn

from binance_client import BinanceWebSocketClient
from stream_manager import StreamManager
from models import (
    StreamSubscription,
    ConnectionStatus,
    WebSocketMessage,
    CustomRequest
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class WebSocketManager:
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()
        self.binance_client: Optional[BinanceWebSocketClient] = None
        self.stream_manager = StreamManager()
    
    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)
        logger.info(f"Client connected. Total connections: {len(self.active_connections)}")
    
    def disconnect(self, websocket: WebSocket):
        self.active_connections.discard(websocket)
        logger.info(f"Client disconnected. Total connections: {len(self.active_connections)}")
    
    async def broadcast(self, message: dict):
        """Broadcast message to all connected clients"""
        disconnected = set()
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except Exception as e:
                logger.error(f"Failed to send message to client: {e}")
                disconnected.add(connection)
        
        for conn in disconnected:
            self.disconnect(conn)


manager = WebSocketManager()


async def on_binance_message(message: dict):
    """Handle messages from Binance WebSocket"""
    if message["type"] == "data":
        processed = manager.stream_manager.process_message(message["data"])
        if processed:
            await manager.broadcast({
                "type": "stream_data",
                "data": processed
            })
    else:
        await manager.broadcast(message)


@asynccontextmanager
async def lifespan(app: FastAPI):
    manager.binance_client = BinanceWebSocketClient(on_message=on_binance_message)
    await manager.binance_client.connect()
    yield
    if manager.binance_client:
        await manager.binance_client.disconnect()


app = FastAPI(title="Binance WebSocket GUI", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/status")
async def get_status():
    """Get connection status"""
    if not manager.binance_client:
        return {"connected": False, "error": "Client not initialized"}
    
    status = manager.binance_client.get_status()
    return status.dict()


@app.get("/api/streams")
async def get_streams():
    """Get active streams"""
    return {
        "streams": list(manager.stream_manager.active_subscriptions.keys()),
        "stats": manager.stream_manager.get_stream_stats()
    }


@app.get("/api/stream/{stream_name}/data")
async def get_stream_data(stream_name: str, limit: int = 100):
    """Get historical data for a stream"""
    data = manager.stream_manager.get_stream_data(stream_name, limit)
    return {"stream": stream_name, "data": data}


@app.post("/api/stream/{stream_name}/export")
async def export_stream_data(stream_name: str, format: str = "json"):
    """Export stream data"""
    exported = manager.stream_manager.export_stream_data(stream_name, format)
    if exported:
        return JSONResponse(
            content={"data": exported},
            headers={
                "Content-Disposition": f"attachment; filename={stream_name}_{datetime.now().isoformat()}.{format}"
            }
        )
    raise HTTPException(status_code=404, detail="No data available for export")


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for frontend clients"""
    await manager.connect(websocket)
    
    try:
        while True:
            data = await websocket.receive_json()
            
            if data.get("action") == "subscribe":
                subscriptions = data.get("subscriptions", [])
                stream_names = []
                
                for sub_data in subscriptions:
                    try:
                        subscription = StreamSubscription(**sub_data)
                        stream_name = manager.stream_manager.add_subscription(subscription)
                        stream_names.append(stream_name)
                    except Exception as e:
                        await websocket.send_json({
                            "type": "error",
                            "data": {"message": f"Invalid subscription: {e}"}
                        })
                        continue
                
                if stream_names and manager.binance_client:
                    result = await manager.binance_client.subscribe(stream_names)
                    await websocket.send_json({
                        "type": "subscription_result",
                        "data": result
                    })
            
            elif data.get("action") == "unsubscribe":
                stream_names = data.get("streams", [])
                
                for stream_name in stream_names:
                    manager.stream_manager.remove_subscription(stream_name)
                
                if stream_names and manager.binance_client:
                    result = await manager.binance_client.unsubscribe(stream_names)
                    await websocket.send_json({
                        "type": "unsubscription_result",
                        "data": result
                    })
            
            elif data.get("action") == "list_subscriptions":
                if manager.binance_client:
                    result = await manager.binance_client.list_subscriptions()
                    await websocket.send_json({
                        "type": "subscription_list",
                        "data": result
                    })
            
            elif data.get("action") == "custom_request":
                request = data.get("request", {})
                if manager.binance_client:
                    result = await manager.binance_client.send_custom_request(request)
                    await websocket.send_json({
                        "type": "custom_request_result",
                        "data": result
                    })
            
            elif data.get("action") == "get_stream_data":
                stream_name = data.get("stream")
                limit = data.get("limit", 100)
                stream_data = manager.stream_manager.get_stream_data(stream_name, limit)
                await websocket.send_json({
                    "type": "historical_data",
                    "data": {"stream": stream_name, "data": stream_data}
                })
            
            elif data.get("action") == "clear_stream_data":
                stream_name = data.get("stream")
                manager.stream_manager.clear_stream_data(stream_name)
                await websocket.send_json({
                    "type": "data_cleared",
                    "data": {"stream": stream_name}
                })
            
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        manager.disconnect(websocket)


# Serve frontend files
@app.get("/")
async def serve_index():
    frontend_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "frontend", "index.html")
    return FileResponse(frontend_path)

# Serve static files (CSS, JS)
@app.get("/js/{file_path:path}")
async def serve_js(file_path: str):
    full_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "frontend", "js", file_path)
    return FileResponse(full_path)

@app.get("/css/{file_path:path}")
async def serve_css(file_path: str):
    full_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "frontend", "css", file_path)
    return FileResponse(full_path)


if __name__ == "__main__":
    uvicorn.run(
        "app:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        log_level="info"
    )