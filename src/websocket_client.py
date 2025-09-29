import asyncio
import json
import websockets
from typing import List, Set, Optional, Dict, Any
import structlog
from datetime import datetime
from .utils import parse_ticker_data, get_backoff_delay, format_price_data
from .redis_manager import RedisManager

logger = structlog.get_logger()

class BybitWebSocketClient:
    """WebSocket client for Bybit API."""
    
    def __init__(self, redis_manager: RedisManager, config: Optional[Dict[str, Any]] = None):
        if config is None:
            config = {}
            
        self.ws_url = config.get('ws_url', 'wss://stream.bybit.com/v5/public/linear')
        self.redis_manager = redis_manager
        self.websocket: Optional[websockets.WebSocketServerProtocol] = None
        self.subscribed_symbols: Set[str] = set()
        self.is_connected = False
        self.reconnect_attempts = 0
        self.max_reconnect_attempts = config.get('max_reconnect_attempts', 10)
        self.reconnect_interval = config.get('reconnect_interval', 5.0)
        self.ping_interval = 20.0  # Send ping every 20 seconds
        self.pong_timeout = 10.0   # Wait 10 seconds for pong
        self.ping_task: Optional[asyncio.Task] = None
        self.pong_received = asyncio.Event()
        
    async def connect(self) -> bool:
        """Connect to Bybit WebSocket."""
        try:
            logger.info("Connecting to Bybit WebSocket", url=self.ws_url)
            
            # Connect with timeout
            self.websocket = await asyncio.wait_for(
                websockets.connect(self.ws_url),
                timeout=10.0
            )
            
            logger.info("WebSocket connected successfully")
            self.is_connected = True
            self.reconnect_attempts = 0
            
            # Start ping task
            self.ping_task = asyncio.create_task(self._ping_loop())
            
            # Resubscribe to previously subscribed symbols
            if self.subscribed_symbols:
                symbols = list(self.subscribed_symbols)
                self.subscribed_symbols.clear()  # Clear to allow resubscription
                await self.subscribe_to_symbols(symbols)
            
            return True
            
        except Exception as error:
            logger.error("Failed to connect to WebSocket", error=str(error))
            self.is_connected = False
            raise error
            
    async def _ping_loop(self):
        """Send periodic ping messages."""
        try:
            while self.is_connected and self.websocket:
                await asyncio.sleep(self.ping_interval)
                
                if self.is_connected and self.websocket:
                    # Send ping
                    ping_message = json.dumps({"op": "ping"})
                    await self.websocket.send(ping_message)
                    logger.debug("Sent ping to server")
                    
                    # Wait for pong with timeout
                    self.pong_received.clear()
                    try:
                        await asyncio.wait_for(
                            self.pong_received.wait(),
                            timeout=self.pong_timeout
                        )
                        logger.debug("Received pong from server")
                    except asyncio.TimeoutError:
                        logger.error("Pong timeout - connection might be dead")
                        await self.websocket.close()
                        break
                        
        except asyncio.CancelledError:
            logger.debug("Ping loop cancelled")
        except Exception as error:
            logger.error("Error in ping loop", error=str(error))
            
    async def listen(self):
        """Listen for WebSocket messages."""
        try:
            async for message in self.websocket:
                try:
                    data = json.loads(message)
                    
                    # Handle pong messages
                    if data.get('op') == 'pong':
                        self.pong_received.set()
                        continue
                    
                    # Handle subscription responses
                    if data.get('op') == 'subscribe':
                        if data.get('success') is True:
                            logger.info("Subscription successful", req_id=data.get('req_id'))
                        else:
                            logger.error("Subscription failed", data=data)
                        continue
                    
                    # Handle ticker data
                    ticker_data = parse_ticker_data(data)
                    if ticker_data:
                        symbol = ticker_data['symbol']
                        price = ticker_data['price']
                        timestamp = ticker_data['timestamp']
                        coin_name = symbol.replace('USDT', '')
                        
                        # Format and display
                        formatted_data = format_price_data(symbol, price, timestamp)
                        print(formatted_data)
                        
                        # Store in Redis (hash format only)
                        await self.redis_manager.store_price_data(coin_name, price, timestamp, symbol)
                        
                except json.JSONDecodeError as error:
                    logger.error("Failed to parse JSON message", error=str(error))
                except Exception as error:
                    logger.error("Error processing message", error=str(error))
                    
        except websockets.exceptions.ConnectionClosed as error:
            logger.warning("WebSocket closed", code=error.code, reason=error.reason)
            self.is_connected = False
            
            # Cancel ping task
            if self.ping_task and not self.ping_task.done():
                self.ping_task.cancel()
                
            # Attempt reconnection
            if self.reconnect_attempts < self.max_reconnect_attempts:
                await self._schedule_reconnect()
            else:
                logger.error("Max reconnection attempts reached. Giving up.")
                
        except Exception as error:
            logger.error("Error in WebSocket listener", error=str(error))
            self.is_connected = False
            
    async def _schedule_reconnect(self):
        """Schedule reconnection with exponential backoff."""
        delay = get_backoff_delay(self.reconnect_attempts, self.reconnect_interval)
        logger.info(
            "Scheduling reconnection attempt",
            attempt=f"{self.reconnect_attempts + 1}/{self.max_reconnect_attempts}",
            delay_ms=f"{delay * 1000:.0f}"
        )
        
        await asyncio.sleep(delay)
        self.reconnect_attempts += 1
        
        try:
            await self.connect()
        except Exception as error:
            logger.error("Reconnection failed", error=str(error))
            
    async def subscribe_to_symbols(self, symbols: List[str]) -> bool:
        """Subscribe to ticker updates for symbols."""
        if not self.is_connected or not self.websocket:
            logger.warning("WebSocket not connected. Cannot subscribe to symbols.")
            return False
            
        new_symbols = [symbol for symbol in symbols if symbol not in self.subscribed_symbols]
        
        if not new_symbols:
            logger.info("All symbols already subscribed")
            return True
            
        try:
            subscribe_message = {
                "op": "subscribe",
                "args": [f"tickers.{symbol}" for symbol in new_symbols]
            }
            
            await self.websocket.send(json.dumps(subscribe_message))
            
            # Add to subscribed symbols
            self.subscribed_symbols.update(new_symbols)
            
            logger.info("Subscribed to symbols", symbols=new_symbols)
            return True
            
        except Exception as error:
            logger.error("Failed to subscribe to symbols", error=str(error))
            return False
            
    async def unsubscribe_from_symbols(self, symbols: List[str]) -> bool:
        """Unsubscribe from ticker updates for symbols."""
        if not self.is_connected or not self.websocket:
            logger.warning("WebSocket not connected. Cannot unsubscribe from symbols.")
            return False
            
        subscribed_to_remove = [symbol for symbol in symbols if symbol in self.subscribed_symbols]
        
        if not subscribed_to_remove:
            logger.info("No symbols to unsubscribe")
            return True
            
        try:
            unsubscribe_message = {
                "op": "unsubscribe",
                "args": [f"tickers.{symbol}" for symbol in subscribed_to_remove]
            }
            
            await self.websocket.send(json.dumps(unsubscribe_message))
            
            # Remove from subscribed symbols
            self.subscribed_symbols.difference_update(subscribed_to_remove)
            
            logger.info("Unsubscribed from symbols", symbols=subscribed_to_remove)
            return True
            
        except Exception as error:
            logger.error("Failed to unsubscribe from symbols", error=str(error))
            return False
            
    async def update_subscriptions(self, new_symbols: List[str]):
        """Update subscriptions to match new symbol list."""
        current_symbols = list(self.subscribed_symbols)
        to_add = [s for s in new_symbols if s not in current_symbols]
        to_remove = [s for s in current_symbols if s not in new_symbols]
        
        if to_remove:
            await self.unsubscribe_from_symbols(to_remove)
            
        if to_add:
            await self.subscribe_to_symbols(to_add)
            
    async def disconnect(self):
        """Disconnect WebSocket."""
        logger.info("Disconnecting WebSocket...")
        
        # Cancel ping task
        if self.ping_task and not self.ping_task.done():
            self.ping_task.cancel()
            try:
                await self.ping_task
            except asyncio.CancelledError:
                pass
                
        if self.websocket:
            await self.websocket.close()
            
        self.is_connected = False
        self.subscribed_symbols.clear()
        
    def get_status(self) -> Dict[str, Any]:
        """Get current status."""
        return {
            'connected': self.is_connected,
            'subscribed_symbols': list(self.subscribed_symbols),
            'reconnect_attempts': self.reconnect_attempts
        }