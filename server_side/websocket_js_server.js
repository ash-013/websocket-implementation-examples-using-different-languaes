const WebSocket = require('ws');
const http = require('http');
const url = require('url');

class WebSocketJavaScriptServer {
    constructor() {
        this.clients = new Set();
        this.clientCounter = 0;
        this.server = null;
        this.wss = null;
    }

    start(port = 9007, host = 'localhost') {
        // Create HTTP server
        this.server = http.createServer();
        
        // Create WebSocket server
        this.wss = new WebSocket.Server({ 
            server: this.server,
            path: '/websocket'
        });

        // Handle WebSocket connections
        this.wss.on('connection', (ws, request) => {
            this.handleConnection(ws, request);
        });

        // Handle HTTP requests
        this.server.on('request', (req, res) => {
            this.handleHttpRequest(req, res);
        });

        // Start the server
        this.server.listen(port, host, () => {
            console.log(`JavaScript WebSocket Server started on ws://${host}:${port}/websocket`);
            console.log(`HTTP status endpoint: http://${host}:${port}/status`);
        });

        // Handle server errors
        this.server.on('error', (error) => {
            console.error('Server error:', error);
        });
    }

    handleConnection(ws, request) {
        // Register client
        this.registerClient(ws, request);

        // Handle messages
        ws.on('message', (data) => {
            this.handleMessage(ws, data);
        });

        // Handle disconnection
        ws.on('close', (code, reason) => {
            this.unregisterClient(ws);
            console.log(`Client ${ws.clientId} disconnected. Code: ${code}, Reason: ${reason}`);
        });

        // Handle errors
        ws.on('error', (error) => {
            console.error(`Client ${ws.clientId} error:`, error);
            this.unregisterClient(ws);
        });
    }

    registerClient(ws, request) {
        this.clients.add(ws);
        this.clientCounter++;
        ws.clientId = this.clientCounter;
        ws.connectedAt = new Date().toISOString();

        console.log(`Client ${ws.clientId} connected from ${request.socket.remoteAddress}. Total clients: ${this.clients.size}`);

        // Send welcome message
        const welcomeMessage = {
            type: 'welcome',
            message: `Welcome to JavaScript WebSocket Server!`,
            client_id: ws.clientId,
            timestamp: new Date().toISOString()
        };

        this.sendToClient(ws, welcomeMessage);
    }

    unregisterClient(ws) {
        this.clients.delete(ws);
        const clientId = ws.clientId || 'Unknown';
        console.log(`Client ${clientId} removed. Total clients: ${this.clients.size}`);
    }

    handleMessage(ws, data) {
        try {
            const message = data.toString();
            const clientId = ws.clientId || 'Unknown';
            
            console.log(`Received from client ${clientId}: ${message}`);

            let parsedData = null;
            
            // Try to parse as JSON
            try {
                parsedData = JSON.parse(message);
            } catch (e) {
                // Not JSON, treat as plain text
            }

            // Handle specific message types
            if (parsedData && parsedData.type === 'ping') {
                const pongResponse = {
                    type: 'pong',
                    timestamp: new Date().toISOString()
                };
                this.sendToClient(ws, pongResponse);
                return;
            }

            // Broadcast message to all other clients
            const response = {
                type: 'message',
                from: `Client ${clientId}`,
                message: message,
                timestamp: new Date().toISOString()
            };

            this.broadcastMessage(response, ws);

            // Send confirmation to sender
            const confirmation = {
                type: 'confirmation',
                message: `Message sent to ${this.clients.size - 1} other clients`,
                original_message: message,
                timestamp: new Date().toISOString()
            };

            this.sendToClient(ws, confirmation);

        } catch (error) {
            console.error('Error handling message:', error);
            
            const errorResponse = {
                type: 'error',
                message: 'Error processing your message',
                error: error.message,
                timestamp: new Date().toISOString()
            };

            this.sendToClient(ws, errorResponse);
        }
    }

    sendToClient(ws, data) {
        if (ws.readyState === WebSocket.OPEN) {
            try {
                const message = typeof data === 'string' ? data : JSON.stringify(data);
                ws.send(message);
            } catch (error) {
                console.error('Error sending to client:', error);
            }
        }
    }

    broadcastMessage(data, excludeClient = null) {
        const message = typeof data === 'string' ? data : JSON.stringify(data);
        
        this.clients.forEach(client => {
            if (client !== excludeClient && client.readyState === WebSocket.OPEN) {
                try {
                    client.send(message);
                } catch (error) {
                    console.error('Error broadcasting to client:', error);
                    this.unregisterClient(client);
                }
            }
        });
    }

    handleHttpRequest(req, res) {
        const pathname = url.parse(req.url).pathname;

        if (pathname === '/status') {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({
                active_connections: this.clients.size,
                server: 'JavaScript WebSocket Server',
                timestamp: new Date().toISOString(),
                uptime: process.uptime()
            }));
        } else {
            res.writeHead(404, { 'Content-Type': 'text/plain' });
            res.end('Not Found');
        }
    }

    stop() {
        // Close all client connections
        this.clients.forEach(client => {
            if (client.readyState === WebSocket.OPEN) {
                client.close(1000, 'Server shutting down');
            }
        });

        // Close WebSocket server
        if (this.wss) {
            this.wss.close();
        }

        // Close HTTP server
        if (this.server) {
            this.server.close();
        }

        console.log('Server stopped');
    }

    getStats() {
        return {
            totalClients: this.clients.size,
            totalConnectionsEver: this.clientCounter,
            uptime: process.uptime()
        };
    }
}

// Main execution
function main() {
    const server = new WebSocketJavaScriptServer();

    // Handle graceful shutdown
    process.on('SIGINT', () => {
        console.log('\nShutting down server...');
        server.stop();
        process.exit(0);
    });

    process.on('SIGTERM', () => {
        console.log('\nShutting down server...');
        server.stop();
        process.exit(0);
    });

    // Start the server
    server.start();

    // Log stats every 30 seconds (optional)
    setInterval(() => {
        const stats = server.getStats();
        if (stats.totalClients > 0) {
            console.log(`Stats - Active: ${stats.totalClients}, Total ever: ${stats.totalConnectionsEver}, Uptime: ${Math.floor(stats.uptime)}s`);
        }
    }, 30000);
}

// Export for use as a module
module.exports = WebSocketJavaScriptServer;

// Run if this file is executed directly
if (require.main === module) {
    main();
}

/*
To run this JavaScript WebSocket server:

1. Install dependencies:
   npm init -y
   npm install ws

2. Save this code as websocket_js_server.js

3. Run the server:
   node websocket_js_server.js

The server will start on ws://localhost:9007/websocket
You can check the status at http://localhost:9007/status

Features:
- WebSocket server with HTTP status endpoint
- Client registration and management
- JSON message support
- Message broadcasting
- Ping/pong support
- Error handling
- Graceful shutdown
- Connection statistics
- Support for both text and JSON messages

Connect using: ws://localhost:9007/websocket
*/