// WebSocket client that works in both Node.js and Browser environments

// Check if running in Node.js or Browser
const isNode = typeof window === 'undefined';

// Import WebSocket for Node.js
let WebSocketImpl;
if (isNode) {
    try {
        WebSocketImpl = require('ws');
    } catch (e) {
        console.error('Please install ws package: npm install ws');
        process.exit(1);
    }
} else {
    WebSocketImpl = WebSocket;
}

class WebSocketJavaScriptClient {
    constructor() {
        this.socket = null;
        this.isConnected = false;
        this.reconnectAttempts = 0;
        this.maxReconnectAttempts = 5;
        this.reconnectDelay = 1000;
    }

    async connect(uri = 'ws://localhost:9007/websocket') {
        try {
            console.log(`Connecting to ${uri}...`);
            
            this.socket = new WebSocketImpl(uri);
            
            return new Promise((resolve, reject) => {
                // Connection opened
                this.socket.onopen = () => {
                    this.isConnected = true;
                    this.reconnectAttempts = 0;
                    console.log('✅ Connected successfully!');
                    resolve(true);
                };

                // Message received
                this.socket.onmessage = (event) => {
                    this.handleMessage(event.data);
                };

                // Connection closed
                this.socket.onclose = (event) => {
                    this.isConnected = false;
                    console.log(`Connection closed. Code: ${event.code}, Reason: ${event.reason || 'No reason'}`);
                    
                    // Auto-reconnect if not intentional
                    if (event.code !== 1000 && this.reconnectAttempts < this.maxReconnectAttempts) {
                        this.attemptReconnect(uri);
                    }
                };

                // Connection error
                this.socket.onerror = (error) => {
                    console.error('Connection error:', error);
                    reject(false);
                };

                // Timeout for connection
                setTimeout(() => {
                    if (!this.isConnected) {
                        reject(false);
                    }
                }, 5000);
            });

        } catch (error) {
            console.error('Failed to connect:', error);
            return false;
        }
    }

    attemptReconnect(uri) {
        this.reconnectAttempts++;
        console.log(`Attempting to reconnect... (${this.reconnectAttempts}/${this.maxReconnectAttempts})`);
        
        setTimeout(() => {
            this.connect(uri);
        }, this.reconnectDelay * this.reconnectAttempts);
    }

    disconnect() {
        if (this.socket && this.isConnected) {
            this.socket.close(1000, 'Client disconnecting');
            this.isConnected = false;
            console.log('Disconnected from server');
        }
    }

    sendMessage(message) {
        if (this.isConnected && this.socket) {
            try {
                this.socket.send(message);
                console.log(`📤 Sent: ${message}`);
            } catch (error) {
                console.error('Error sending message:', error);
            }
        } else {
            console.error('❌ Not connected to server');
        }
    }

    sendJsonMessage(type, content) {
        const message = {
            type: type,
            content: content,
            timestamp: new Date().toISOString()
        };
        this.sendMessage(JSON.stringify(message));
    }

    sendPing() {
        const pingMessage = {
            type: 'ping',
            timestamp: new Date().toISOString()
        };
        this.sendMessage(JSON.stringify(pingMessage));
    }

    handleMessage(data) {
        try {
            // Try to parse as JSON
            let parsedData = null;
            try {
                parsedData = JSON.parse(data);
            } catch (e) {
                // Not JSON, treat as plain text
            }

            if (parsedData) {
                const messageType = parsedData.type || 'unknown';
                
                switch (messageType) {
                    case 'welcome':
                        console.log(`🎉 ${parsedData.message}`);
                        if (parsedData.client_id) {
                            console.log(`   Your client ID: ${parsedData.client_id}`);
                        }
                        break;

                    case 'message':
                        console.log(`📨 ${parsedData.from}: ${parsedData.message}`);
                        break;

                    case 'confirmation':
                        console.log(`✅ ${parsedData.message}`);
                        break;

                    case 'pong':
                        console.log(`🏓 Pong received at ${parsedData.timestamp}`);
                        break;

                    case 'error':
                        console.log(`❌ Error: ${parsedData.message}`);
                        if (parsedData.error) {
                            console.log(`   Details: ${parsedData.error}`);
                        }
                        break;

                    default:
                        console.log('📤 Server:', JSON.stringify(parsedData, null, 2));
                }
            } else {
                console.log(`📤 Server: ${data}`);
            }

        } catch (error) {
            console.error('Error handling message:', error);
        }
    }

    // For Node.js interactive mode
    async runInteractiveMode() {
        if (!isNode) {
            console.log('Interactive mode is only available in Node.js environment');
            return;
        }

        const readline = require('readline');
        const rl = readline.createInterface({
            input: process.stdin,
            output: process.stdout
        });

        console.log('\n🚀 WebSocket Client - Interactive Mode');
        console.log('Commands:');
        console.log('  - Type any message to send to server');
        console.log('  - "ping" to send a ping');
        console.log('  - "quit" to exit');
        console.log('  - "help" to show this help');
        console.log('-'.repeat(50));

        const askQuestion = () => {
            rl.question('💬 You: ', (input) => {
                const command = input.trim().toLowerCase();

                if (command === 'quit' || command === 'exit') {
                    this.disconnect();
                    rl.close();
                    return;
                } else if (command === 'ping') {
                    this.sendPing();
                } else if (command === 'help') {
                    console.log('Commands: ping, quit, help, or any message');
                } else if (input.trim()) {
                    this.sendMessage(input.trim());
                }

                if (this.isConnected) {
                    askQuestion();
                } else {
                    rl.close();
                }
            });
        };

        askQuestion();

        rl.on('close', () => {
            console.log('\nExiting...');
            this.disconnect();
        });
    }

    // Get connection status
    getStatus() {
        return {
            connected: this.isConnected,
            reconnectAttempts: this.reconnectAttempts,
            socket: this.socket ? 'initialized' : 'null'
        };
    }
}

// Utility functions
async function sendSingleMessage(uri, message) {
    const client = new WebSocketJavaScriptClient();
    
    try {
        if (await client.connect(uri)) {
            client.sendMessage(message);
            
            // Wait a bit for response
            await new Promise(resolve => setTimeout(resolve, 2000));
            
            client.disconnect();
        }
    } catch (error) {
        console.error('Error sending single message:', error);
    }
}

async function testConnection(uri) {
    const client = new WebSocketJavaScriptClient();
    
    try {
        if (await client.connect(uri)) {
            console.log('✅ Connection test successful');
            
            // Send test messages
            client.sendMessage('Hello from JavaScript client!');
            await new Promise(resolve => setTimeout(resolve, 1000));
            
            client.sendPing();
            await new Promise(resolve => setTimeout(resolve, 1000));
            
            client.sendJsonMessage('test', { message: 'This is a test message' });
            await new Promise(resolve => setTimeout(resolve, 2000));
            
            client.disconnect();
        } else {
            console.log('❌ Connection test failed');
        }
    } catch (error) {
        console.error('Connection test error:', error);
    }
}

// Main function for Node.js
async function main() {
    if (!isNode) {
        console.log('Main function is for Node.js environment only');
        return;
    }

    const client = new WebSocketJavaScriptClient();
    const serverUri = 'ws://localhost:9007/websocket';

    console.log('JavaScript WebSocket Client');
    console.log('1. Interactive mode');
    console.log('2. Send single message');
    console.log('3. Connection test');
    console.log('4. Custom server URI');

    const readline = require('readline');
    const rl = readline.createInterface({
        input: process.stdin,
        output: process.stdout
    });

    rl.question('Choose option (1-4): ', async (choice) => {
        rl.close();

        try {
            switch (choice.trim()) {
                case '1':
                    if (await client.connect(serverUri)) {
                        await client.runInteractiveMode();
                    }
                    break;

                case '2':
                    const rl2 = require('readline').createInterface({
                        input: process.stdin,
                        output: process.stdout
                    });
                    rl2.question('Enter message: ', async (message) => {
                        rl2.close();
                        if (message.trim()) {
                            await sendSingleMessage(serverUri, message.trim());
                        }
                    });
                    break;

                case '3':
                    await testConnection(serverUri);
                    break;

                case '4':
                    const rl3 = require('readline').createInterface({
                        input: process.stdin,
                        output: process.stdout
                    });
                    rl3.question('Enter WebSocket URI: ', async (customUri) => {
                        rl3.close();
                        const uri = customUri.trim() || serverUri;
                        if (await client.connect(uri)) {
                            await client.runInteractiveMode();
                        }
                    });
                    break;

                default:
                    console.log('Invalid option, starting interactive mode...');
                    if (await client.connect(serverUri)) {
                        await client.runInteractiveMode();
                    }
            }
        } catch (error) {
            console.error('Unexpected error:', error);
        }
    });
}

// Export for use as a module
if (isNode) {
    module.exports = { WebSocketJavaScriptClient, sendSingleMessage, testConnection };
    
    // Run if this file is executed directly
    if (require.main === module) {
        main();
    }
} else {
    // For browser environment, attach to window
    window.WebSocketJavaScriptClient = WebSocketJavaScriptClient;
}

/*
To use this JavaScript WebSocket client:

For Node.js:
1. Install dependencies:
   npm install ws readline

2. Save this code as websocket_js_client.js

3. Make sure the JavaScript WebSocket server is running

4. Run the client:
   node websocket_js_client.js

For Browser:
1. Include this script in your HTML:
   <script src="websocket_js_client.js"></script>

2. Use the client:
   const client = new WebSocketJavaScriptClient();
   await client.connect('ws://localhost:9007/websocket');
   client.sendMessage('Hello from browser!');

Features:
- Works in both Node.js and Browser environments
- Interactive chat mode (Node.js only)
- JSON message support
- Ping/pong functionality
- Auto-reconnection with exponential backoff
- Single message mode
- Connection testing
- Custom server URI support
- Proper error handling
- Connection status monitoring

Default connection: ws://localhost:9007/websocket
*/