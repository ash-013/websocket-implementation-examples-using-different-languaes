#include <iostream>
#include <string>
#include <thread>
#include <websocketpp/config/asio_no_tls.hpp>
#include <websocketpp/server.hpp>

typedef websocketpp::server<websocketpp::config::asio> server;

class WebSocketServer {
public:
    WebSocketServer() {
        // Set logging settings
        m_server.set_access_channels(websocketpp::log::alevel::all);
        m_server.clear_access_channels(websocketpp::log::alevel::frame_payload);
        
        // Initialize Asio
        m_server.init_asio();
        
        // Set message handler
        m_server.set_message_handler([this](websocketpp::connection_hdl hdl, server::message_ptr msg) {
            on_message(hdl, msg);
        });
        
        // Set open handler
        m_server.set_open_handler([this](websocketpp::connection_hdl hdl) {
            on_open(hdl);
        });
        
        // Set close handler
        m_server.set_close_handler([this](websocketpp::connection_hdl hdl) {
            on_close(hdl);
        });
    }
    
    void run(uint16_t port) {
        // Listen on port
        m_server.listen(port);
        
        // Start the accept loop
        m_server.start_accept();
        
        std::cout << "WebSocket server started on port " << port << std::endl;
        
        // Run the asio loop
        m_server.run();
    }
    
private:
    void on_open(websocketpp::connection_hdl hdl) {
        std::cout << "New connection opened" << std::endl;
        m_connections.insert(hdl);
    }
    
    void on_close(websocketpp::connection_hdl hdl) {
        std::cout << "Connection closed" << std::endl;
        m_connections.erase(hdl);
    }
    
    void on_message(websocketpp::connection_hdl hdl, server::message_ptr msg) {
        std::cout << "Received: " << msg->get_payload() << std::endl;
        
        // Echo the message back to all connected clients
        std::string response = "Echo: " + msg->get_payload();
        for (auto& conn : m_connections) {
            m_server.send(conn, response, websocketpp::frame::opcode::text);
        }
    }
    
    server m_server;
    std::set<websocketpp::connection_hdl, std::owner_less<websocketpp::connection_hdl>> m_connections;
};

int main() {
    WebSocketServer server;
    server.run(9002);
    return 0;
}

/*
To compile and run:
1. Install websocketpp library
2. g++ -std=c++11 -pthread websocket_cpp_server.cpp -o server -lboost_system
3. ./server

Note: You'll need to install websocketpp and boost libraries:
- Ubuntu/Debian: sudo apt-get install libwebsocketpp-dev libboost-all-dev
- macOS: brew install websocketpp boost
*/