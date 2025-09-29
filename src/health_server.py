import asyncio
import json
from typing import Dict, Any, Optional
from aiohttp import web, ClientSession
import structlog
from .websocket_client import BybitWebSocketClient
from .redis_manager import RedisManager

logger = structlog.get_logger()

class HealthCheckServer:
    """HTTP server for health checks and status monitoring."""
    
    def __init__(self, ws_client: BybitWebSocketClient, redis_manager: RedisManager, port: int = 3000):
        self.ws_client = ws_client
        self.redis_manager = redis_manager
        self.port = port
        self.app = web.Application()
        self.runner: Optional[web.AppRunner] = None
        self.site: Optional[web.TCPSite] = None
        
        # Setup routes
        self.app.router.add_get('/health', self.handle_health_check)
        self.app.router.add_get('/status', self.handle_status)
        
    async def start(self, enable_health_check: bool = True):
        """Start the health check server."""
        if not enable_health_check:
            logger.info("Health check server disabled")
            return
            
        try:
            self.runner = web.AppRunner(self.app)
            await self.runner.setup()
            
            self.site = web.TCPSite(self.runner, 'localhost', self.port)
            await self.site.start()
            
            logger.info("Health check server listening", port=self.port)
            
        except Exception as error:
            logger.error("Failed to start health check server", error=str(error))
            raise error
            
    async def handle_health_check(self, request: web.Request) -> web.Response:
        """Handle health check requests."""
        try:
            ws_status = self.ws_client.get_status()
            redis_connected = await self.redis_manager.ping()
            
            is_healthy = ws_status['connected'] and redis_connected
            status = 'healthy' if is_healthy else 'unhealthy'
            
            response_data = {
                'status': status,
                'timestamp': asyncio.get_event_loop().time(),
                'services': {
                    'websocket': {
                        'connected': ws_status['connected'],
                        'subscribed_symbols': len(ws_status['subscribed_symbols']),
                        'reconnect_attempts': ws_status['reconnect_attempts']
                    },
                    'redis': {
                        'connected': redis_connected
                    }
                }
            }
            
            status_code = 200 if is_healthy else 503
            return web.json_response(response_data, status=status_code)
            
        except Exception as error:
            logger.error("Error in health check", error=str(error))
            return web.json_response(
                {'status': 'error', 'error': str(error)},
                status=500
            )
            
    async def handle_status(self, request: web.Request) -> web.Response:
        """Handle detailed status requests."""
        try:
            ws_status = self.ws_client.get_status()
            redis_connected = await self.redis_manager.ping()
            
            # Get latest prices for all subscribed symbols
            latest_prices = {}
            for symbol in ws_status['subscribed_symbols']:
                coin_name = symbol.replace('USDT', '')
                latest_price = await self.redis_manager.get_latest_price(coin_name)
                if latest_price:
                    latest_prices[coin_name] = latest_price
                    
            # Get system information
            import psutil
            import os
            
            response_data = {
                'timestamp': asyncio.get_event_loop().time(),
                'uptime': asyncio.get_event_loop().time(),  # Simplified uptime
                'memory_usage': {
                    'rss': psutil.Process(os.getpid()).memory_info().rss,
                    'vms': psutil.Process(os.getpid()).memory_info().vms
                },
                'websocket': ws_status,
                'redis': {
                    'connected': redis_connected
                },
                'latest_prices': latest_prices
            }
            
            return web.json_response(response_data)
            
        except Exception as error:
            logger.error("Error in status endpoint", error=str(error))
            return web.json_response(
                {'status': 'error', 'error': str(error)},
                status=500
            )
            
    async def stop(self):
        """Stop the health check server."""
        if self.site:
            await self.site.stop()
            logger.info("Health check server stopped")
            
        if self.runner:
            await self.runner.cleanup()