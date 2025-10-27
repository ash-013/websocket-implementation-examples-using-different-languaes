import asyncio
import websockets
import json
import logging
from datetime import datetime

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class WebSocketPythonServer:
    def __init__(self):
        self.clients = set()
        self.client_counter = 0
    
    async def register_client(self, websocket):
        """Register a new client connection"""
        self.clients.add(websocket)
        self.client_counter += 1
        client_id = self.client_counter
        websocket.client_id = client_id
        
        logger.info(f"Client {client_id} connected. Total clients: {len(self.clients)}")
        
        # Send welcome message
        welcome_msg = {
            "type": "welcome",
            "message": f"Welcome to Python WebSocket Server! Your ID: {client_id}",
            "client_id": client_id,
            "timestamp": datetime.now().isoformat()
        }
        await websocket.send(json.dumps(welcome_msg))
    
    async def unregister_client(self, websocket):
        """Unregister a client connection"""
        self.clients.discard(websocket)
        client_id = getattr(websocket, 'client_id', 'Unknown')
        logger.info(f"Client {client_id} disconnected. Total clients: {len(self.clients)}")
    
    async def broadcast_message(self, message, sender_websocket=None):
        """Broadcast message to all connected clients except sender"""
        if self.clients:
            # Create list of clients to send to (exclude sender if specified)
            recipients = self.clients - {sender_websocket} if sender_websocket else self.clients
            
            # Send message to all recipients
            await asyncio.gather(
                *[client.send(message) for client in recipients],
                return_exceptions=True
            )
    
    async def handle_message(self, websocket, message):
        """Handle incoming message from client"""
        try:
            client_id = getattr(websocket, 'client_id', 'Unknown')
            logger.info(f"Received from client {client_id}: {message}")
            
            # Try to parse as JSON
            try:
                data = json.loads(message)
                msg_type = data.get('type', 'text')
                
                if msg_type == 'ping':
                    # Respond to ping
                    pong_response = {
                        "type": "pong",
                        "timestamp": datetime.now().isoformat()
                    }
                    await websocket.send(json.dumps(pong_response))
                    return
                
            except json.JSONDecodeError:
                # Not JSON, treat as plain text
                pass
            
            # Echo message to all clients
            response = {
                "type": "message",
                "from": f"Client {client_id}",
                "message": message,
                "timestamp": datetime.now().isoformat()
            }
            
            await self.broadcast_message(json.dumps(response), sender_websocket=websocket)
            
            # Also send confirmation back to sender
            confirmation = {
                "type": "confirmation",
                "message": "Message sent to all clients",
                "original_message": message,
                "timestamp": datetime.now().isoformat()
            }
            await websocket.send(json.dumps(confirmation))
            
        except Exception as e:
            logger.error(f"Error handling message: {e}")
            error_response = {
                "type": "error",
                "message": "Error processing your message",
                "error": str(e),
                "timestamp": datetime.now().isoformat()
            }
            await websocket.send(json.dumps(error_response))
    
    async def handle_client(self, websocket, path):
        """Handle a client connection"""
        await self.register_client(websocket)
        
        try:
            async for message in websocket:
                await self.handle_message(websocket, message)
        except websockets.exceptions.ConnectionClosed:
            pass
        except Exception as e:
            logger.error(f"Error with client: {e}")
        finally:
            await self.unregister_client(websocket)
    
    def start_server(self, host='localhost', port=9005):
        """Start the WebSocket server"""
        logger.info(f"Starting Python WebSocket Server on {host}:{port}")
        return websockets.serve(self.handle_client, host, port)

async def main():
    server = WebSocketPythonServer()
    
    # Start the server
    start_server = server.start_server()
    
    logger.info("Server started! Connect to ws://localhost:9005")
    logger.info("Press Ctrl+C to stop the server")
    
    try:
        await start_server
        await asyncio.Future()  # Run forever
    except KeyboardInterrupt:
        logger.info("Server shutting down...")

if __name__ == "__main__":
    asyncio.run(main())

"""
To install dependencies:
pip install websockets

To run:
python websocket_python_server.py

The server will start on ws://localhost:9005
You can test it with the Python client or any WebSocket client tool.

Features:
- JSON message handling
- Client registration/deregistration
- Message broadcasting
- Ping/pong support
- Error handling
- Logging
"""