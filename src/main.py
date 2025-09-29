import asyncio
import os
import json
import signal
from pathlib import Path
from typing import Dict, List, Any, Optional
from dotenv import load_dotenv
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import structlog

from .utils import validate_coin_symbol, GracefulShutdown
from .redis_manager import RedisManager
from .websocket_client import BybitWebSocketClient
from .health_server import HealthCheckServer

# Load environment variables
load_dotenv()

logger = structlog.get_logger()

class ConfigFileHandler(FileSystemEventHandler):
    """Handler for configuration file changes."""
    
    def __init__(self, callback):
        self.callback = callback
        super().__init__()
        
    def on_modified(self, event):
        if not event.is_directory and event.src_path.endswith('coins.json'):
            logger.info("Configuration file changed, reloading...")
            asyncio.create_task(self.callback())

class CryptoPriceBot:
    """Main application class for the crypto price bot."""
    
    def __init__(self):
        # Get current directory
        self.base_dir = Path(__file__).parent.parent
        self.config_path = self.base_dir / 'config' / 'coins.json'
        
        # Initialize components
        redis_config = {
            'host': os.getenv('REDIS_HOST', 'localhost'),
            'port': int(os.getenv('REDIS_PORT', 9091)),
            'password': os.getenv('REDIS_PASSWORD') or None,
            'db': int(os.getenv('REDIS_DB', 0))
        }
        
        ws_config = {
            'ws_url': os.getenv('BYBIT_WS_URL', 'wss://stream.bybit.com/v5/public/linear'),
            'max_reconnect_attempts': int(os.getenv('RECONNECT_MAX_ATTEMPTS', 10)),
            'reconnect_interval': float(os.getenv('RECONNECT_INTERVAL_MS', 5000)) / 1000
        }
        
        self.redis_manager = RedisManager(redis_config)
        self.ws_client = BybitWebSocketClient(self.redis_manager, ws_config)
        self.health_server = HealthCheckServer(
            self.ws_client, 
            self.redis_manager, 
            int(os.getenv('HEALTH_CHECK_PORT', 3000))
        )
        
        self.config_observer: Optional[Observer] = None
        self.current_config = {'coins': []}
        self.shutdown_handler = GracefulShutdown()
        
    async def load_config(self) -> List[str]:
        """Load configuration from coins.json file."""
        try:
            with open(self.config_path, 'r') as f:
                config = json.load(f)
                
            # Validate coins
            valid_coins = []
            for coin in config.get('coins', []):
                if validate_coin_symbol(coin):
                    valid_coins.append(coin)
                else:
                    logger.warning("Invalid coin symbol", coin=coin)
                    
            self.current_config = {'coins': valid_coins}
            logger.info("Loaded configuration", coins=valid_coins)
            
            return valid_coins
            
        except Exception as error:
            logger.error("Failed to load configuration", error=str(error))
            raise error
            
    def setup_config_watcher(self):
        """Setup file watcher for configuration changes."""
        logger.info("Setting up configuration file watcher...")
        
        event_handler = ConfigFileHandler(self.reload_config)
        self.config_observer = Observer()
        self.config_observer.schedule(
            event_handler, 
            str(self.config_path.parent), 
            recursive=False
        )
        self.config_observer.start()
        
    async def reload_config(self):
        """Reload configuration and update subscriptions."""
        try:
            new_coins = await self.load_config()
            
            # Update WebSocket subscriptions
            if self.ws_client.is_connected:
                await self.ws_client.update_subscriptions(new_coins)
                
        except Exception as error:
            logger.error("Failed to reload configuration", error=str(error))
            
    async def initialize(self):
        """Initialize the bot."""
        logger.info("=================================================")
        logger.info("Crypto Futures Price Bot - Starting... (Python)")
        logger.info("=================================================")
        
        # Load initial configuration
        coins = await self.load_config()
        
        # Connect to Redis
        logger.info("Connecting to Redis...")
        await self.redis_manager.connect()
        
        # Connect to WebSocket
        logger.info("Connecting to Bybit WebSocket...")
        await self.ws_client.connect()
        
        # Subscribe to initial coins
        await self.ws_client.subscribe_to_symbols(coins)
        
        # Setup config watcher
        self.setup_config_watcher()
        
        # Start health check server
        enable_health_check = os.getenv('ENABLE_HEALTH_CHECK', 'false').lower() == 'true'
        await self.health_server.start(enable_health_check)
        
        # Setup graceful shutdown
        self.shutdown_handler.add_cleanup_task(self.cleanup)
        self.shutdown_handler.setup_signal_handlers()
        
        logger.info("=================================================")
        logger.info("Bot initialized successfully!")
        logger.info("Receiving real-time prices...")
        logger.info("=================================================")
        
    async def cleanup(self):
        """Cleanup resources."""
        logger.info("Starting shutdown process...")
        
        # Stop health check server
        await self.health_server.stop()
        
        # Stop config watcher
        if self.config_observer:
            self.config_observer.stop()
            self.config_observer.join()
            
        # Disconnect WebSocket
        await self.ws_client.disconnect()
        
        # Disconnect Redis
        await self.redis_manager.disconnect()
        
        logger.info("Shutdown complete")
        
    async def run(self):
        """Run the bot."""
        try:
            await self.initialize()
            
            # Start WebSocket listener
            listen_task = asyncio.create_task(self.ws_client.listen())
            
            # Wait for shutdown or listener to complete
            shutdown_task = asyncio.create_task(self.shutdown_handler.wait_for_shutdown())
            
            done, pending = await asyncio.wait(
                [listen_task, shutdown_task],
                return_when=asyncio.FIRST_COMPLETED
            )
            
            # Cancel remaining tasks
            for task in pending:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                    
        except Exception as error:
            logger.error("Fatal error", error=str(error))
            await self.cleanup()
            raise error

async def main():
    """Main entry point."""
    bot = CryptoPriceBot()
    await bot.run()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Received KeyboardInterrupt, shutting down...")
    except Exception as error:
        logger.error("Unhandled error", error=str(error))
        raise