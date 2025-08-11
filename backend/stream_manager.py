import asyncio
from typing import Dict, List, Set, Optional
from collections import defaultdict, deque
from datetime import datetime
import json
import logging

from models import StreamSubscription, StreamType, KlineInterval

logger = logging.getLogger(__name__)


class StreamManager:
    def __init__(self, max_data_points: int = 1000):
        self.active_subscriptions: Dict[str, StreamSubscription] = {}
        self.stream_data: Dict[str, deque] = defaultdict(lambda: deque(maxlen=max_data_points))
        self.stream_stats: Dict[str, dict] = {}
        self.max_data_points = max_data_points
        
    def create_stream_name(self, subscription: StreamSubscription) -> str:
        """Create stream name from subscription"""
        return subscription.to_stream_name()
    
    def parse_stream_name(self, stream_name: str) -> Optional[StreamSubscription]:
        """Parse stream name into subscription object"""
        try:
            parts = stream_name.split('@')
            if len(parts) != 2:
                return None
            
            symbol = parts[0]
            stream_info = parts[1]
            
            if '_' in stream_info:
                stream_parts = stream_info.split('_')
                stream_type = stream_parts[0]
                
                if stream_type == "kline":
                    interval = stream_parts[1] if len(stream_parts) > 1 else None
                    return StreamSubscription(
                        symbol=symbol,
                        stream_type=StreamType.KLINE,
                        interval=KlineInterval(interval) if interval else None
                    )
            else:
                stream_type_map = {
                    "trade": StreamType.TRADE,
                    "aggTrade": StreamType.AGG_TRADE,
                    "miniTicker": StreamType.MINI_TICKER,
                    "ticker": StreamType.TICKER,
                    "bookTicker": StreamType.BOOK_TICKER,
                    "depth": StreamType.DEPTH,
                    "depth5": StreamType.DEPTH_5,
                    "depth10": StreamType.DEPTH_10,
                    "depth20": StreamType.DEPTH_20
                }
                
                if stream_info in stream_type_map:
                    return StreamSubscription(
                        symbol=symbol,
                        stream_type=stream_type_map[stream_info]
                    )
            
            return None
        except Exception as e:
            logger.error(f"Failed to parse stream name {stream_name}: {e}")
            return None
    
    def add_subscription(self, subscription: StreamSubscription) -> str:
        """Add a subscription and return stream name"""
        stream_name = self.create_stream_name(subscription)
        self.active_subscriptions[stream_name] = subscription
        
        if stream_name not in self.stream_stats:
            self.stream_stats[stream_name] = {
                "message_count": 0,
                "last_update": None,
                "first_update": datetime.now(),
                "errors": 0
            }
        
        logger.info(f"Added subscription: {stream_name}")
        return stream_name
    
    def remove_subscription(self, stream_name: str) -> bool:
        """Remove a subscription"""
        if stream_name in self.active_subscriptions:
            del self.active_subscriptions[stream_name]
            logger.info(f"Removed subscription: {stream_name}")
            return True
        return False
    
    def process_message(self, message: dict) -> Optional[dict]:
        """Process incoming WebSocket message"""
        try:
            if "stream" in message:
                stream_name = message["stream"]
                data = message.get("data", {})
            else:
                stream_name = self._identify_stream_from_data(message)
                data = message
            
            if stream_name and stream_name in self.active_subscriptions:
                processed_data = {
                    "stream": stream_name,
                    "data": data,
                    "timestamp": datetime.now().isoformat()
                }
                
                self.stream_data[stream_name].append(processed_data)
                
                stats = self.stream_stats[stream_name]
                stats["message_count"] += 1
                stats["last_update"] = datetime.now()
                
                return processed_data
            
            return None
            
        except Exception as e:
            logger.error(f"Failed to process message: {e}")
            return None
    
    def _identify_stream_from_data(self, data: dict) -> Optional[str]:
        """Try to identify stream from data structure"""
        if "e" in data:
            event_type = data["e"]
            symbol = data.get("s", "").lower()
            
            event_to_stream = {
                "trade": "trade",
                "aggTrade": "aggTrade",
                "kline": "kline",
                "24hrMiniTicker": "miniTicker",
                "24hrTicker": "ticker",
                "bookTicker": "bookTicker"
            }
            
            if event_type in event_to_stream and symbol:
                stream_type = event_to_stream[event_type]
                if event_type == "kline" and "k" in data:
                    interval = data["k"].get("i")
                    return f"{symbol}@{stream_type}_{interval}"
                else:
                    return f"{symbol}@{stream_type}"
        
        return None
    
    def get_stream_data(self, stream_name: str, limit: Optional[int] = None) -> List[dict]:
        """Get data for a specific stream"""
        if stream_name not in self.stream_data:
            return []
        
        data = list(self.stream_data[stream_name])
        if limit:
            return data[-limit:]
        return data
    
    def get_all_stream_data(self, limit: Optional[int] = None) -> Dict[str, List[dict]]:
        """Get data for all streams"""
        result = {}
        for stream_name in self.active_subscriptions:
            result[stream_name] = self.get_stream_data(stream_name, limit)
        return result
    
    def get_stream_stats(self) -> Dict[str, dict]:
        """Get statistics for all streams"""
        return self.stream_stats.copy()
    
    def clear_stream_data(self, stream_name: Optional[str] = None):
        """Clear data for specific stream or all streams"""
        if stream_name:
            if stream_name in self.stream_data:
                self.stream_data[stream_name].clear()
                logger.info(f"Cleared data for stream: {stream_name}")
        else:
            self.stream_data.clear()
            logger.info("Cleared all stream data")
    
    def export_stream_data(self, stream_name: str, format: str = "json") -> Optional[str]:
        """Export stream data in specified format"""
        data = self.get_stream_data(stream_name)
        
        if not data:
            return None
        
        if format == "json":
            return json.dumps(data, indent=2)
        elif format == "csv":
            import csv
            import io
            
            output = io.StringIO()
            if data:
                fieldnames = set()
                for item in data:
                    if "data" in item:
                        fieldnames.update(item["data"].keys())
                
                writer = csv.DictWriter(output, fieldnames=["timestamp", "stream"] + list(fieldnames))
                writer.writeheader()
                
                for item in data:
                    row = {
                        "timestamp": item.get("timestamp"),
                        "stream": item.get("stream")
                    }
                    if "data" in item:
                        row.update(item["data"])
                    writer.writerow(row)
                
                return output.getvalue()
        
        return None