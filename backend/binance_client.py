import asyncio
import json
import logging
from typing import Dict, Set, Optional, Callable, Any
from datetime import datetime, timedelta
import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException
from collections import deque
import time

from models import StreamSubscription, SubscriptionRequest, ConnectionStatus

logger = logging.getLogger(__name__)


class BinanceWebSocketClient:
    BASE_URL = "wss://stream.binance.com:9443"
    COMBINED_STREAM_PATH = "/stream"
    RAW_STREAM_PATH = "/ws"
    
    MAX_STREAMS_PER_CONNECTION = 1024
    MAX_MESSAGES_PER_SECOND = 5
    PING_INTERVAL = 20
    CONNECTION_TIMEOUT = 60
    RECONNECT_DELAY = 5
    MAX_RECONNECT_DELAY = 60
    
    def __init__(self, on_message: Optional[Callable] = None):
        self.websocket: Optional[websockets.WebSocketClientProtocol] = None
        self.active_streams: Set[str] = set()
        self.on_message = on_message
        self.is_connected = False
        self.connection_start_time: Optional[datetime] = None
        self.last_ping_time: Optional[datetime] = None
        
        self.message_queue = deque(maxlen=100)
        self.message_timestamps = deque(maxlen=self.MAX_MESSAGES_PER_SECOND)
        
        self.reconnect_attempts = 0
        self.reconnect_task: Optional[asyncio.Task] = None
        self.ping_task: Optional[asyncio.Task] = None
        self.listen_task: Optional[asyncio.Task] = None
        
        self.request_id_counter = 1
        
    async def connect(self):
        """Establish WebSocket connection to Binance"""
        try:
            if self.active_streams:
                streams = "&".join([f"streams={s}" for s in self.active_streams])
                url = f"{self.BASE_URL}{self.COMBINED_STREAM_PATH}?{streams}"
            else:
                url = f"{self.BASE_URL}{self.RAW_STREAM_PATH}/!ticker@arr"
            
            logger.info(f"Connecting to {url}")
            self.websocket = await websockets.connect(
                url,
                ping_interval=None,
                close_timeout=10
            )
            
            self.is_connected = True
            self.connection_start_time = datetime.now()
            self.reconnect_attempts = 0
            
            self.ping_task = asyncio.create_task(self._ping_loop())
            self.listen_task = asyncio.create_task(self._listen())
            
            logger.info("Successfully connected to Binance WebSocket")
            
            if self.on_message:
                await self.on_message({
                    "type": "status",
                    "data": {"connected": True, "message": "Connected to Binance WebSocket"}
                })
                
        except Exception as e:
            logger.error(f"Connection failed: {e}")
            self.is_connected = False
            await self._schedule_reconnect()
    
    async def disconnect(self):
        """Close WebSocket connection"""
        self.is_connected = False
        
        if self.ping_task:
            self.ping_task.cancel()
        if self.listen_task:
            self.listen_task.cancel()
        if self.reconnect_task:
            self.reconnect_task.cancel()
            
        if self.websocket:
            await self.websocket.close()
            self.websocket = None
            
        logger.info("Disconnected from Binance WebSocket")
    
    async def _listen(self):
        """Listen for messages from WebSocket"""
        try:
            async for message in self.websocket:
                try:
                    data = json.loads(message)
                    
                    if "result" in data or "id" in data:
                        logger.debug(f"Response: {data}")
                        if self.on_message:
                            await self.on_message({
                                "type": "subscription",
                                "data": data
                            })
                    else:
                        if self.on_message:
                            await self.on_message({
                                "type": "data",
                                "data": data
                            })
                            
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse message: {e}")
                    
        except ConnectionClosed:
            logger.warning("WebSocket connection closed")
            self.is_connected = False
            await self._schedule_reconnect()
        except Exception as e:
            logger.error(f"Listen error: {e}")
            self.is_connected = False
            await self._schedule_reconnect()
    
    async def _ping_loop(self):
        """Send ping frames to keep connection alive"""
        while self.is_connected:
            try:
                await asyncio.sleep(self.PING_INTERVAL)
                if self.websocket:
                    pong_waiter = await self.websocket.ping()
                    await asyncio.wait_for(pong_waiter, timeout=10)
                    self.last_ping_time = datetime.now()
                    logger.debug("Ping successful")
            except Exception as e:
                logger.error(f"Ping failed: {e}")
                self.is_connected = False
                await self._schedule_reconnect()
                break
    
    async def _schedule_reconnect(self):
        """Schedule reconnection with exponential backoff"""
        if self.reconnect_task and not self.reconnect_task.done():
            return
            
        delay = min(
            self.RECONNECT_DELAY * (2 ** self.reconnect_attempts),
            self.MAX_RECONNECT_DELAY
        )
        self.reconnect_attempts += 1
        
        logger.info(f"Reconnecting in {delay} seconds (attempt {self.reconnect_attempts})")
        
        if self.on_message:
            await self.on_message({
                "type": "status",
                "data": {
                    "connected": False,
                    "message": f"Reconnecting in {delay} seconds"
                }
            })
        
        self.reconnect_task = asyncio.create_task(self._reconnect(delay))
    
    async def _reconnect(self, delay: float):
        """Reconnect to WebSocket after delay"""
        await asyncio.sleep(delay)
        await self.connect()
    
    async def subscribe(self, streams: list[str]) -> dict:
        """Subscribe to streams"""
        if not self.is_connected:
            return {"error": "Not connected to WebSocket"}
        
        if not await self._check_rate_limit():
            return {"error": "Rate limit exceeded"}
        
        new_streams = set(streams) - self.active_streams
        if len(self.active_streams) + len(new_streams) > self.MAX_STREAMS_PER_CONNECTION:
            return {"error": f"Cannot exceed {self.MAX_STREAMS_PER_CONNECTION} streams per connection"}
        
        request = SubscriptionRequest(
            method="SUBSCRIBE",
            params=list(new_streams),
            id=self._get_next_request_id()
        )
        
        try:
            await self.websocket.send(request.json())
            self.active_streams.update(new_streams)
            logger.info(f"Subscribed to: {new_streams}")
            return {"success": True, "streams": list(new_streams)}
        except Exception as e:
            logger.error(f"Subscribe failed: {e}")
            return {"error": str(e)}
    
    async def unsubscribe(self, streams: list[str]) -> dict:
        """Unsubscribe from streams"""
        if not self.is_connected:
            return {"error": "Not connected to WebSocket"}
        
        if not await self._check_rate_limit():
            return {"error": "Rate limit exceeded"}
        
        streams_to_remove = set(streams) & self.active_streams
        if not streams_to_remove:
            return {"error": "No active subscriptions for given streams"}
        
        request = SubscriptionRequest(
            method="UNSUBSCRIBE",
            params=list(streams_to_remove),
            id=self._get_next_request_id()
        )
        
        try:
            await self.websocket.send(request.json())
            self.active_streams.difference_update(streams_to_remove)
            logger.info(f"Unsubscribed from: {streams_to_remove}")
            return {"success": True, "streams": list(streams_to_remove)}
        except Exception as e:
            logger.error(f"Unsubscribe failed: {e}")
            return {"error": str(e)}
    
    async def list_subscriptions(self) -> dict:
        """List current subscriptions"""
        if not self.is_connected:
            return {"error": "Not connected to WebSocket"}
        
        if not await self._check_rate_limit():
            return {"error": "Rate limit exceeded"}
        
        request = SubscriptionRequest(
            method="LIST_SUBSCRIPTIONS",
            id=self._get_next_request_id()
        )
        
        try:
            await self.websocket.send(request.json())
            return {"success": True}
        except Exception as e:
            logger.error(f"List subscriptions failed: {e}")
            return {"error": str(e)}
    
    async def send_custom_request(self, request: dict) -> dict:
        """Send custom request to WebSocket"""
        if not self.is_connected:
            return {"error": "Not connected to WebSocket"}
        
        if not await self._check_rate_limit():
            return {"error": "Rate limit exceeded"}
        
        try:
            if "id" not in request:
                request["id"] = self._get_next_request_id()
            
            await self.websocket.send(json.dumps(request))
            logger.info(f"Sent custom request: {request}")
            return {"success": True, "request_id": request["id"]}
        except Exception as e:
            logger.error(f"Custom request failed: {e}")
            return {"error": str(e)}
    
    async def _check_rate_limit(self) -> bool:
        """Check if we're within rate limits"""
        now = time.time()
        self.message_timestamps = deque(
            [t for t in self.message_timestamps if now - t < 1],
            maxlen=self.MAX_MESSAGES_PER_SECOND
        )
        
        if len(self.message_timestamps) >= self.MAX_MESSAGES_PER_SECOND:
            return False
        
        self.message_timestamps.append(now)
        return True
    
    def _get_next_request_id(self) -> int:
        """Get next request ID"""
        self.request_id_counter += 1
        return self.request_id_counter
    
    def get_status(self) -> ConnectionStatus:
        """Get connection status"""
        uptime = 0
        if self.connection_start_time:
            uptime = (datetime.now() - self.connection_start_time).total_seconds()
        
        return ConnectionStatus(
            connected=self.is_connected,
            endpoint=self.BASE_URL,
            active_streams=list(self.active_streams),
            message_rate=len(self.message_timestamps),
            last_ping=self.last_ping_time,
            uptime_seconds=uptime
        )