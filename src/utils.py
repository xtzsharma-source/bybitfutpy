import os
import structlog
import asyncio
import signal
from datetime import datetime
from typing import Optional, Callable, Any

# Configure structured logging
structlog.configure(
    processors=[
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.processors.JSONRenderer()
    ],
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
    wrapper_class=structlog.stdlib.BoundLogger,
    cache_logger_on_first_use=True,
)

logger = structlog.get_logger()

def format_price_data(symbol: str, price: str, timestamp: Optional[datetime] = None) -> str:
    """Format price data for display and storage."""
    coin_name = symbol.replace('USDT', '')
    if timestamp is None:
        timestamp = datetime.now()
    
    formatted_timestamp = timestamp.isoformat() + 'Z'
    return f"{coin_name}|{price}|{formatted_timestamp}"

def parse_ticker_data(data: dict) -> Optional[dict]:
    """Parse Bybit ticker data."""
    try:
        if data.get('topic') and 'tickers' in data['topic']:
            ticker_data = data.get('data')
            if ticker_data and ticker_data.get('symbol') and ticker_data.get('lastPrice'):
                timestamp_ms = ticker_data.get('updatedTime')
                if timestamp_ms:
                    timestamp = datetime.fromtimestamp(int(timestamp_ms) / 1000)
                else:
                    timestamp = datetime.now()
                
                return {
                    'symbol': ticker_data['symbol'],
                    'price': ticker_data['lastPrice'],
                    'timestamp': timestamp
                }
    except Exception as error:
        logger.error("Error parsing ticker data", error=str(error))
    
    return None

def validate_coin_symbol(symbol: str) -> bool:
    """Validate coin symbol format."""
    return (isinstance(symbol, str) and 
            len(symbol) > 4 and 
            symbol.endswith('USDT'))

def get_backoff_delay(attempt_number: int, base_delay: float = 1.0, max_delay: float = 30.0) -> float:
    """Calculate exponential backoff delay with jitter."""
    import random
    delay = min(base_delay * (2 ** attempt_number), max_delay)
    # Add jitter to prevent thundering herd
    return delay + random.random()

class GracefulShutdown:
    """Handle graceful shutdown for async applications."""
    
    def __init__(self):
        self.shutdown_event = asyncio.Event()
        self.cleanup_tasks = []
        
    def add_cleanup_task(self, task: Callable):
        """Add a cleanup task to be executed on shutdown."""
        self.cleanup_tasks.append(task)
        
    def setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown."""
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, self._signal_handler)
            
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        logger.info(f"Received signal {signum}, starting graceful shutdown...")
        asyncio.create_task(self.shutdown())
        
    async def shutdown(self):
        """Execute graceful shutdown."""
        try:
            # Execute cleanup tasks
            for cleanup_task in self.cleanup_tasks:
                try:
                    if asyncio.iscoroutinefunction(cleanup_task):
                        await cleanup_task()
                    else:
                        cleanup_task()
                except Exception as error:
                    logger.error("Error during cleanup", error=str(error))
            
            logger.info("Graceful shutdown completed")
            self.shutdown_event.set()
            
        except Exception as error:
            logger.error("Error during shutdown", error=str(error))
        finally:
            # Force exit if needed
            await asyncio.sleep(1)
            os._exit(0)
            
    async def wait_for_shutdown(self):
        """Wait for shutdown signal."""
        await self.shutdown_event.wait()