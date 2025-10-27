import asyncio
import websockets
import json
import logging
from datetime import datetime
import sys

# Set up logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class WebSocketPythonClient:
    def __init__(self):
        self.websocket = None
        self.running = False
    
    async def connect(self, uri="ws://localhost:9005"):
        """Connect to WebSocket server"""
        try:
            logger.info(f"Connecting to {uri}...")
            self.websocket = await websockets.connect(uri)
            self.running = True
            logger.info("Connected successfully!")
            return True
        except Exception as e:
            logger.error(f"Failed to connect: {e}")
            return False
    
    async def disconnect(self):
        """Disconnect from WebSocket server"""
        if self.websocket and not self.websocket.closed:
            self.running = False
            await self.websocket.close()
            logger.info("Disconnected from server")
    
    async def send_message(self, message):
        """Send a message to the server"""
        if self.websocket and not self.websocket.closed:
            try:
                await self.websocket.send(message)
                logger.info(f"Sent: {message}")
            except Exception as e:
                logger.error(f"Error sending message: {e}")
        else:
            logger.error("Not connected to server")
    
    async def send_json_message(self, message_type, content):
        """Send a JSON message to the server"""
        message = {
            "type": message_type,
            "content": content,
            "timestamp": datetime.now().isoformat()
        }
        await self.send_message(json.dumps(message))
    
    async def send_ping(self):
        """Send a ping to the server"""
        ping_message = {
            "type": "ping",
            "timestamp": datetime.now().isoformat()
        }
        await self.send_message(json.dumps(ping_message))
    
    async def listen_for_messages(self):
        """Listen for incoming messages from the server"""
        try:
            while self.running and self.websocket:
                message = await self.websocket.recv()
                await self.handle_received_message(message)
        except websockets.exceptions.ConnectionClosed:
            logger.info("Server closed the connection")
        except Exception as e:
            logger.error(f"Error receiving messages: {e}")
        finally:
            self.running = False
    
    async def handle_received_message(self, message):
        """Handle received message from server"""
        try:
            # Try to parse as JSON
            try:
                data = json.loads(message)
                msg_type = data.get('type', 'unknown')
                
                if msg_type == 'welcome':
                    print(f"🎉 {data['message']}")
                elif msg_type == 'message':
                    print(f"📨 {data['from']}: {data['message']}")
                elif msg_type == 'confirmation':
                    print(f"✅ {data['message']}")
                elif msg_type == 'pong':
                    print(f"🏓 Pong received at {data['timestamp']}")
                elif msg_type == 'error':
                    print(f"❌ Error: {data['message']}")
                else:
                    print(f"📤 Server: {json.dumps(data, indent=2)}")
                    
            except json.JSONDecodeError:
                # Not JSON, treat as plain text
                print(f"📤 Server: {message}")
                
        except Exception as e:
            logger.error(f"Error handling received message: {e}")
    
    async def interactive_mode(self):
        """Run the client in interactive mode"""
        # Start listening for messages in the background
        listen_task = asyncio.create_task(self.listen_for_messages())
        
        print("\n🚀 WebSocket Client - Interactive Mode")
        print("Commands:")
        print("  - Type any message to send to server")
        print("  - 'ping' to send a ping")
        print("  - 'quit' to exit")
        print("  - 'help' to show this help")
        print("-" * 50)
        
        try:
            while self.running:
                try:
                    # Get user input (non-blocking)
                    user_input = await asyncio.get_event_loop().run_in_executor(
                        None, input, "💬 You: "
                    )
                    
                    if user_input.lower() in ['quit', 'exit', 'q']:
                        break
                    elif user_input.lower() == 'ping':
                        await self.send_ping()
                    elif user_input.lower() == 'help':
                        print("Commands: ping, quit, help, or any message")
                    elif user_input.strip():
                        await self.send_message(user_input)
                    
                except KeyboardInterrupt:
                    break
                except Exception as e:
                    logger.error(f"Error in interactive mode: {e}")
                    
        finally:
            listen_task.cancel()
            await self.disconnect()

async def send_single_message(uri, message):
    """Send a single message and close connection"""
    try:
        async with websockets.connect(uri) as websocket:
            await websocket.send(message)
            print(f"Sent: {message}")
            
            # Wait for response
            response = await websocket.recv()
            print(f"Received: {response}")
            
    except Exception as e:
        logger.error(f"Error: {e}")

async def main():
    client = WebSocketPythonClient()
    
    print("Python WebSocket Client")
    print("1. Interactive mode")
    print("2. Send single message")
    print("3. Connection test")
    
    try:
        choice = input("Choose option (1, 2, or 3): ").strip()
        
        if choice == "1":
            if await client.connect():
                await client.interactive_mode()
        
        elif choice == "2":
            message = input("Enter message: ").strip()
            await send_single_message("ws://localhost:9005", message)
        
        elif choice == "3":
            if await client.connect():
                await client.send_message("Hello from Python client!")
                await asyncio.sleep(1)
                await client.send_ping()
                await asyncio.sleep(2)
                await client.disconnect()
        
        else:
            print("Invalid option")
            
    except KeyboardInterrupt:
        print("\nExiting...")
    except Exception as e:
        logger.error(f"Unexpected error: {e}")

if __name__ == "__main__":
    asyncio.run(main())

"""
To install dependencies:
pip install websockets

To run:
python websocket_python_client.py

Make sure the Python WebSocket server is running before starting the client.

Features:
- Interactive chat mode
- JSON message support
- Ping/pong functionality
- Single message mode
- Connection testing
- Proper error handling
"""