import asyncio
import redis.asyncio as redis
from typing import Optional, Dict, Any
import structlog
from datetime import datetime

logger = structlog.get_logger()

class RedisManager:
    """Redis manager for storing cryptocurrency price data."""
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        if config is None:
            config = {}
            
        self.config = {
            'host': config.get('host', 'localhost'),
            'port': config.get('port', 9091),
            'password': config.get('password'),
            'db': config.get('db', 0)
        }
        
        self.client: Optional[redis.Redis] = None
        self.is_connected = False
        
    async def connect(self) -> bool:
        """Connect to Redis database."""
        try:
            # Build connection URL
            if self.config['password']:
                url = f"redis://:{self.config['password']}@{self.config['host']}:{self.config['port']}/{self.config['db']}"
            else:
                url = f"redis://{self.config['host']}:{self.config['port']}/{self.config['db']}"
            
            # Create Redis client with connection pool
            self.client = redis.from_url(
                url,
                encoding="utf-8",
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=5,
                retry_on_timeout=True,
                health_check_interval=30
            )
            
            # Test connection
            await self.client.ping()
            self.is_connected = True
            logger.info("Redis: Connected and ready")
            return True
            
        except Exception as error:
            logger.error("Failed to connect to Redis", error=str(error))
            self.is_connected = False
            raise error
            
    async def store_price_data(self, coin_name: str, price: str, timestamp: Optional[datetime] = None, original_symbol: Optional[str] = None) -> bool:
        """Store price data in Redis with hash format only."""
        if not self.is_connected or not self.client:
            # Silently skip storage when Redis is not connected
            return False
            
        try:
            # Format timestamp
            if timestamp is None:
                timestamp = datetime.utcnow()
            timestamp_str = timestamp.isoformat() + "Z"
            
            # Generate original symbol if not provided
            if original_symbol is None:
                original_symbol = f"{coin_name}USDT"
            
            # Store only hash format: bybit_futures:COINNAME -> {ltp, timestamp, original_symbol}
            hash_key = f"bybit_futures:{coin_name}"
            hash_data = {
                "ltp": str(price),
                "timestamp": timestamp_str,
                "original_symbol": original_symbol
            }
            await self.client.hset(hash_key, mapping=hash_data)
            
            logger.debug("Updated price data", coin=coin_name, price=price, format="hash_only")
            return True
            
        except Exception as error:
            logger.error("Failed to store price", coin=coin_name, error=str(error))
            return False
            
    async def get_latest_price(self, coin_name: str) -> Optional[Dict[str, Any]]:
        """Get latest price for a coin."""
        if not self.is_connected or not self.client:
            logger.warning("Redis not connected")
            return None
            
        try:
            key = f"bybit:{coin_name}"
            value = await self.client.get(key)
            
            if value:
                return {
                    'price': float(value),
                    'coin_name': coin_name
                }
            return None
            
        except Exception as error:
            logger.error("Failed to get latest price", coin=coin_name, error=str(error))
            return None
            
    async def get_all_latest_prices(self) -> Dict[str, float]:
        """Get all latest prices."""
        if not self.is_connected or not self.client:
            return {}
            
        try:
            # Get all bybit:* keys
            keys = await self.client.keys("bybit:*")
            if not keys:
                return {}
                
            # Get all values at once
            values = await self.client.mget(keys)
            
            # Build result dictionary
            result = {}
            for key, value in zip(keys, values):
                if value:
                    coin_name = key.replace('bybit:', '')
                    result[coin_name] = float(value)
                    
            return result
            
        except Exception as error:
            logger.error("Failed to get all latest prices", error=str(error))
            return {}
            
    async def ping(self) -> bool:
        """Test Redis connection."""
        if not self.is_connected or not self.client:
            return False
            
        try:
            await self.client.ping()
            return True
        except Exception as error:
            logger.error("Redis ping failed", error=str(error))
            return False
            
    async def disconnect(self):
        """Disconnect from Redis."""
        if self.client:
            try:
                await self.client.aclose()
                logger.info("Redis: Disconnected")
            except Exception as error:
                logger.error("Error disconnecting from Redis", error=str(error))
            finally:
                self.is_connected = False
                self.client = None