#include <iostream>
#include <string>
#include <thread>
#include <chrono>
#include <websocketpp/config/asio_no_tls_client.hpp>
#include <websocketpp/client.hpp>

typedef websocketpp::client<websocketpp::config::asio_client> client;

class WebSocketClient {
public:
    WebSocketClient() {
        // Set logging settings
        m_client.set_access_channels(websocketpp::log::alevel::all);
        m_client.clear_access_channels(websocketpp::log::alevel::frame_payload);
        
        // Initialize Asio
        m_client.init_asio();
        
        // Set message handler
        m_client.set_message_handler([this](websocketpp::connection_hdl hdl, client::message_ptr msg) {
            on_message(hdl, msg);
        });
        
        // Set open handler
        m_client.set_open_handler([this](websocketpp::connection_hdl hdl) {
            on_open(hdl);
        });
        
        // Set close handler
        m_client.set_close_handler([this](websocketpp::connection_hdl hdl) {
            on_close(hdl);
        });
    }
    
    void connect(const std::string& uri) {
        websocketpp::lib::error_code ec;
        
        client::connection_ptr con = m_client.get_connection(uri, ec);
        if (ec) {
            std::cout << "Could not create connection: " << ec.message() << std::endl;
            return;
        }
        
        m_hdl = con->get_handle();
        m_client.connect(con);
        
        // Run the client in a separate thread
        std::thread client_thread([this]() {
            m_client.run();
        });
        
        client_thread.detach();
    }
    
    void send_message(const std::string& message) {
        if (m_connected) {
            m_client.send(m_hdl, message, websocketpp::frame::opcode::text);
        }
    }
    
    void close() {
        if (m_connected) {
            m_client.close(m_hdl, websocketpp::close::status::normal, "Client closing");
        }
    }
    
private:
    void on_open(websocketpp::connection_hdl hdl) {
        std::cout << "Connected to server" << std::endl;
        m_connected = true;
    }
    
    void on_close(websocketpp::connection_hdl hdl) {
        std::cout << "Connection closed" << std::endl;
        m_connected = false;
    }
    
    void on_message(websocketpp::connection_hdl hdl, client::message_ptr msg) {
        std::cout << "Received: " << msg->get_payload() << std::endl;
    }
    
    client m_client;
    websocketpp::connection_hdl m_hdl;
    bool m_connected = false;
};

int main() {
    WebSocketClient client;
    
    // Connect to WebSocket server
    client.connect("ws://localhost:9002");
    
    // Wait a moment for connection
    std::this_thread::sleep_for(std::chrono::seconds(1));
    
    // Send some messages
    client.send_message("Hello from C++ client!");
    client.send_message("How are you?");
    
    // Keep the client running
    std::this_thread::sleep_for(std::chrono::seconds(5));
    
    client.close();
    return 0;
}

/*
To compile and run:
1. Install websocketpp library
2. g++ -std=c++11 -pthread websocket_cpp_client.cpp -o client -lboost_system
3. ./client

Note: Make sure the server is running before starting the client
*/