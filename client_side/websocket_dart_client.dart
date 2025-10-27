import 'dart:io';
import 'dart:convert';
import 'dart:async';

class WebSocketDartClient {
  WebSocket? _socket;
  bool _isConnected = false;
  late StreamSubscription _messageSubscription;
  
  // Connect to WebSocket server
  Future<bool> connect(String uri) async {
    try {
      print('Connecting to $uri...');
      _socket = await WebSocket.connect(uri);
      _isConnected = true;
      
      print('Connected successfully!');
      
      // Listen for messages
      _messageSubscription = _socket!.listen(
        _handleMessage,
        onDone: () {
          print('Connection closed by server');
          _isConnected = false;
        },
        onError: (error) {
          print('Connection error: $error');
          _isConnected = false;
        },
        cancelOnError: true,
      );
      
      return true;
    } catch (e) {
      print('Failed to connect: $e');
      return false;
    }
  }
  
  // Disconnect from server
  Future<void> disconnect() async {
    if (_isConnected && _socket != null) {
      await _messageSubscription.cancel();
      await _socket!.close();
      _isConnected = false;
      print('Disconnected from server');
    }
  }
  
  // Send a text message
  Future<void> sendMessage(String message) async {
    if (_isConnected && _socket != null) {
      try {
        _socket!.add(message);
        print('Sent: $message');
      } catch (e) {
        print('Error sending message: $e');
      }
    } else {
      print('Not connected to server');
    }
  }
  
  // Send a JSON message
  Future<void> sendJsonMessage(String type, dynamic content) async {
    final message = {
      'type': type,
      'content': content,
      'timestamp': DateTime.now().toIso8601String(),
    };
    await sendMessage(jsonEncode(message));
  }
  
  // Send a ping message
  Future<void> sendPing() async {
    final pingMessage = {
      'type': 'ping',
      'timestamp': DateTime.now().toIso8601String(),
    };
    await sendMessage(jsonEncode(pingMessage));
  }
  
  // Handle incoming messages
  void _handleMessage(dynamic message) {
    try {
      // Try to parse as JSON
      try {
        final data = jsonDecode(message as String);
        final messageType = data['type'] ?? 'unknown';
        
        switch (messageType) {
          case 'welcome':
            print('🎉 ${data['message']}');
            if (data['client_id'] != null) {
              print('   Your client ID: ${data['client_id']}');
            }
            break;
            
          case 'message':
            print('📨 ${data['from']}: ${data['message']}');
            break;
            
          case 'confirmation':
            print('✅ ${data['message']}');
            break;
            
          case 'pong':
            print('🏓 Pong received at ${data['timestamp']}');
            break;
            
          case 'error':
            print('❌ Error: ${data['message']}');
            if (data['error'] != null) {
              print('   Details: ${data['error']}');
            }
            break;
            
          default:
            print('📤 Server: ${_formatJson(data)}');
        }
      } catch (e) {
        // Not JSON, treat as plain text
        print('📤 Server: $message');
      }
    } catch (e) {
      print('Error handling message: $e');
    }
  }
  
  // Format JSON for pretty printing
  String _formatJson(Map<String, dynamic> json) {
    const encoder = JsonEncoder.withIndent('  ');
    return encoder.convert(json);
  }
  
  // Run interactive mode
  Future<void> runInteractiveMode() async {
    print('\n🚀 WebSocket Client - Interactive Mode');
    print('Commands:');
    print('  - Type any message to send to server');
    print('  - "ping" to send a ping');
    print('  - "quit" to exit');
    print('  - "help" to show this help');
    print('-' * 50);
    
    while (_isConnected) {
      try {
        stdout.write('💬 You: ');
        final input = stdin.readLineSync()?.trim() ?? '';
        
        if (input.toLowerCase() == 'quit' || input.toLowerCase() == 'exit') {
          break;
        } else if (input.toLowerCase() == 'ping') {
          await sendPing();
        } else if (input.toLowerCase() == 'help') {
          print('Commands: ping, quit, help, or any message');
        } else if (input.isNotEmpty) {
          await sendMessage(input);
        }
      } catch (e) {
        print('Error in interactive mode: $e');
        break;
      }
    }
    
    await disconnect();
  }
  
  // Get connection status
  bool get isConnected => _isConnected;
}

// Function to send a single message and close
Future<void> sendSingleMessage(String uri, String message) async {
  try {
    final socket = await WebSocket.connect(uri);
    print('Connected, sending: $message');
    
    socket.add(message);
    
    // Wait for response
    final response = await socket.first;
    print('Received: $response');
    
    await socket.close();
  } catch (e) {
    print('Error: $e');
  }
}

// Function to test connection
Future<void> testConnection(String uri) async {
  final client = WebSocketDartClient();
  
  if (await client.connect(uri)) {
    print('✅ Connection test successful');
    
    // Send test messages
    await client.sendMessage('Hello from Dart client!');
    await Future.delayed(Duration(seconds: 1));
    
    await client.sendPing();
    await Future.delayed(Duration(seconds: 1));
    
    await client.sendJsonMessage('test', {'message': 'This is a test message'});
    await Future.delayed(Duration(seconds: 2));
    
    await client.disconnect();
  } else {
    print('❌ Connection test failed');
  }
}

void main() async {
  final client = WebSocketDartClient();
  const serverUri = 'ws://localhost:9006';
  
  print('Dart WebSocket Client');
  print('1. Interactive mode');
  print('2. Send single message');
  print('3. Connection test');
  print('4. Custom server URI');
  
  stdout.write('Choose option (1-4): ');
  final choice = stdin.readLineSync()?.trim() ?? '';
  
  try {
    switch (choice) {
      case '1':
        if (await client.connect(serverUri)) {
          await client.runInteractiveMode();
        }
        break;
        
      case '2':
        stdout.write('Enter message: ');
        final message = stdin.readLineSync()?.trim() ?? '';
        if (message.isNotEmpty) {
          await sendSingleMessage(serverUri, message);
        }
        break;
        
      case '3':
        await testConnection(serverUri);
        break;
        
      case '4':
        stdout.write('Enter WebSocket URI: ');
        final customUri = stdin.readLineSync()?.trim() ?? serverUri;
        if (await client.connect(customUri)) {
          await client.runInteractiveMode();
        }
        break;
        
      default:
        print('Invalid option, starting interactive mode...');
        if (await client.connect(serverUri)) {
          await client.runInteractiveMode();
        }
    }
  } catch (e) {
    print('Unexpected error: $e');
  }
}

/*
To run this Dart WebSocket client:

1. Create a new Dart project:
   dart create websocket_client
   cd websocket_client

2. Replace the content of bin/websocket_client.dart with this code

3. Make sure the Dart WebSocket server is running

4. Run the client:
   dart run

Features:
- Interactive chat mode
- JSON message support
- Ping/pong functionality
- Single message mode
- Connection testing
- Custom server URI support
- Pretty JSON formatting
- Proper error handling
- Graceful disconnection

The client will connect to ws://localhost:9006 by default
(make sure the Dart WebSocket server is running first)
*/