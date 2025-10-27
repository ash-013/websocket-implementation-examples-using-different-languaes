import 'dart:io';
import 'dart:convert';
import 'dart:async';

class WebSocketDartServer {
  final Set<WebSocket> _clients = <WebSocket>{};
  int _clientCounter = 0;
  late HttpServer _server;
  
  // Start the WebSocket server
  Future<void> start({String host = 'localhost', int port = 9006}) async {
    try {
      _server = await HttpServer.bind(host, port);
      print('Dart WebSocket Server started on ws://$host:$port');
      print('Listening for connections...');
      
      await for (HttpRequest request in _server) {
        if (WebSocketTransformer.isUpgradeRequest(request)) {
          await _handleWebSocketConnection(request);
        } else {
          await _handleHttpRequest(request);
        }
      }
    } catch (e) {
      print('Error starting server: $e');
    }
  }
  
  // Handle WebSocket connections
  Future<void> _handleWebSocketConnection(HttpRequest request) async {
    try {
      WebSocket socket = await WebSocketTransformer.upgrade(request);
      await _registerClient(socket);
      
      // Listen for messages
      socket.listen(
        (dynamic message) => _handleMessage(socket, message),
        onDone: () => _unregisterClient(socket),
        onError: (error) {
          print('WebSocket error: $error');
          _unregisterClient(socket);
        },
        cancelOnError: true,
      );
    } catch (e) {
      print('Error handling WebSocket connection: $e');
    }
  }
  
  // Handle HTTP requests (for status or other endpoints)
  Future<void> _handleHttpRequest(HttpRequest request) async {
    if (request.uri.path == '/status') {
      request.response
        ..headers.contentType = ContentType.json
        ..write(jsonEncode({
          'active_connections': _clients.length,
          'server': 'Dart WebSocket Server',
          'timestamp': DateTime.now().toIso8601String(),
        }))
        ..close();
    } else {
      request.response
        ..statusCode = HttpStatus.notFound
        ..write('Not Found')
        ..close();
    }
  }
  
  // Register a new client
  Future<void> _registerClient(WebSocket socket) async {
    _clients.add(socket);
    _clientCounter++;
    
    final clientId = _clientCounter;
    socket.clientId = clientId; // Custom property
    
    print('Client $clientId connected. Total clients: ${_clients.length}');
    
    // Send welcome message
    final welcomeMessage = {
      'type': 'welcome',
      'message': 'Welcome to Dart WebSocket Server!',
      'client_id': clientId,
      'timestamp': DateTime.now().toIso8601String(),
    };
    
    socket.add(jsonEncode(welcomeMessage));
  }
  
  // Unregister a client
  void _unregisterClient(WebSocket socket) {
    _clients.remove(socket);
    final clientId = socket.clientId ?? 'Unknown';
    print('Client $clientId disconnected. Total clients: ${_clients.length}');
  }
  
  // Handle incoming messages
  Future<void> _handleMessage(WebSocket sender, dynamic message) async {
    try {
      final clientId = sender.clientId ?? 'Unknown';
      print('Received from client $clientId: $message');
      
      Map<String, dynamic>? data;
      
      // Try to parse as JSON
      try {
        data = jsonDecode(message as String);
      } catch (e) {
        // Not JSON, treat as plain text
      }
      
      // Handle specific message types
      if (data != null && data['type'] == 'ping') {
        final pongResponse = {
          'type': 'pong',
          'timestamp': DateTime.now().toIso8601String(),
        };
        sender.add(jsonEncode(pongResponse));
        return;
      }
      
      // Broadcast message to all clients
      final response = {
        'type': 'message',
        'from': 'Client $clientId',
        'message': message.toString(),
        'timestamp': DateTime.now().toIso8601String(),
      };
      
      await _broadcastMessage(jsonEncode(response), exclude: sender);
      
      // Send confirmation to sender
      final confirmation = {
        'type': 'confirmation',
        'message': 'Message sent to ${_clients.length - 1} other clients',
        'original_message': message.toString(),
        'timestamp': DateTime.now().toIso8601String(),
      };
      
      sender.add(jsonEncode(confirmation));
      
    } catch (e) {
      print('Error handling message: $e');
      
      final errorResponse = {
        'type': 'error',
        'message': 'Error processing your message',
        'error': e.toString(),
        'timestamp': DateTime.now().toIso8601String(),
      };
      
      sender.add(jsonEncode(errorResponse));
    }
  }
  
  // Broadcast message to all clients (optionally exclude sender)
  Future<void> _broadcastMessage(String message, {WebSocket? exclude}) async {
    final targets = exclude != null 
        ? _clients.where((client) => client != exclude).toList()
        : _clients.toList();
    
    for (final client in targets) {
      try {
        client.add(message);
      } catch (e) {
        print('Error sending message to client: $e');
        _unregisterClient(client);
      }
    }
  }
  
  // Stop the server
  Future<void> stop() async {
    // Close all client connections
    for (final client in _clients.toList()) {
      await client.close();
    }
    _clients.clear();
    
    // Close the server
    await _server.close();
    print('Server stopped');
  }
}

// Extension to add custom properties to WebSocket
extension WebSocketExtension on WebSocket {
  static final Map<WebSocket, int> _clientIds = {};
  
  int? get clientId => _clientIds[this];
  set clientId(int? id) {
    if (id != null) {
      _clientIds[this] = id;
    } else {
      _clientIds.remove(this);
    }
  }
}

void main() async {
  final server = WebSocketDartServer();
  
  // Handle shutdown gracefully
  ProcessSignal.sigint.watch().listen((signal) async {
    print('\nShutting down server...');
    await server.stop();
    exit(0);
  });
  
  try {
    await server.start();
  } catch (e) {
    print('Server error: $e');
  }
}

/*
To run this Dart WebSocket server:

1. Create a new Dart project:
   dart create websocket_server
   cd websocket_server

2. Replace the content of bin/websocket_server.dart with this code

3. Run the server:
   dart run

The server will start on ws://localhost:9006
You can check the status at http://localhost:9006/status

Features:
- WebSocket connections handling
- JSON message support
- Client registration/deregistration
- Message broadcasting
- HTTP status endpoint
- Ping/pong support
- Graceful shutdown
- Error handling
*/