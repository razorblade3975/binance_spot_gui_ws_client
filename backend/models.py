from pydantic import BaseModel, Field, validator
from typing import List, Optional, Dict, Any, Literal
from enum import Enum
from datetime import datetime


class StreamType(str, Enum):
    TRADE = "trade"
    AGG_TRADE = "aggTrade"
    KLINE = "kline"
    MINI_TICKER = "miniTicker"
    TICKER = "ticker"
    BOOK_TICKER = "bookTicker"
    DEPTH = "depth"
    DEPTH_5 = "depth5"
    DEPTH_10 = "depth10"
    DEPTH_20 = "depth20"


class KlineInterval(str, Enum):
    ONE_SECOND = "1s"
    ONE_MINUTE = "1m"
    THREE_MINUTES = "3m"
    FIVE_MINUTES = "5m"
    FIFTEEN_MINUTES = "15m"
    THIRTY_MINUTES = "30m"
    ONE_HOUR = "1h"
    TWO_HOURS = "2h"
    FOUR_HOURS = "4h"
    SIX_HOURS = "6h"
    EIGHT_HOURS = "8h"
    TWELVE_HOURS = "12h"
    ONE_DAY = "1d"
    THREE_DAYS = "3d"
    ONE_WEEK = "1w"
    ONE_MONTH = "1M"


class SubscriptionRequest(BaseModel):
    method: Literal["SUBSCRIBE", "UNSUBSCRIBE", "LIST_SUBSCRIPTIONS"]
    params: Optional[List[str]] = []
    id: int = Field(default=1)


class StreamSubscription(BaseModel):
    symbol: str
    stream_type: StreamType
    interval: Optional[KlineInterval] = None
    
    @validator('symbol')
    def lowercase_symbol(cls, v):
        return v.lower()
    
    def to_stream_name(self) -> str:
        if self.stream_type == StreamType.KLINE and self.interval:
            return f"{self.symbol}@{self.stream_type.value}_{self.interval.value}"
        elif self.stream_type in [StreamType.DEPTH_5, StreamType.DEPTH_10, StreamType.DEPTH_20]:
            return f"{self.symbol}@{self.stream_type.value}"
        else:
            return f"{self.symbol}@{self.stream_type.value}"


class ConnectionStatus(BaseModel):
    connected: bool
    endpoint: str
    active_streams: List[str]
    message_rate: float
    last_ping: Optional[datetime] = None
    uptime_seconds: float = 0


class WebSocketMessage(BaseModel):
    type: Literal["data", "error", "status", "subscription"]
    data: Dict[str, Any]
    timestamp: datetime = Field(default_factory=datetime.now)


class CustomRequest(BaseModel):
    method: str
    params: Optional[List[Any]] = []
    id: Optional[int] = 1