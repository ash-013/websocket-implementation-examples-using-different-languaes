import io.ktor.client.*
import io.ktor.client.engine.cio.*
import io.ktor.client.plugins.websocket.*
import io.ktor.http.*
import io.ktor.websocket.*
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.ClosedReceiveChannelException
import java.util.*

class WebSocketKotlinClient {
    
    private val client = HttpClient(CIO) {
        install(WebSockets)
    }
    
    suspend fun connect(host: String = "localhost", port: Int = 9004, path: String = "/websocket") {
        try {
            client.webSocket(
                method = HttpMethod.Get,
                host = host,
                port = port,
                path = path
            ) {
                println("Connected to ws://$host:$port$path")
                
                // Launch a coroutine to handle incoming messages
                val messageReceiver = launch {
                    try {
                        for (frame in incoming) {
                            when (frame) {
                                is Frame.Text -> {
                                    val text = frame.readText()
                                    println("Received: $text")
                                }
                                is Frame.Binary -> {
                                    println("Received binary data")
                                }
                                is Frame.Close -> {
                                    println("Server closed the connection")
                                    break
                                }
                                else -> {
                                    println("Unknown frame type received")
                                }
                            }
                        }
                    } catch (e: ClosedReceiveChannelException) {
                        println("Connection closed by server")
                    } catch (e: Exception) {
                        println("Error receiving messages: ${e.message}")
                    }
                }
                
                // Send some test messages
                send(Frame.Text("Hello from Kotlin client!"))
                delay(1000)
                
                send(Frame.Text("How are you doing, server?"))
                delay(1000)
                
                // Interactive mode
                println("Enter messages (type 'quit' to exit):")
                val scanner = Scanner(System.`in`)
                
                while (true) {
                    val input = withContext(Dispatchers.IO) {
                        scanner.nextLine()
                    }
                    
                    if (input.lowercase() == "quit") {
                        break
                    }
                    
                    send(Frame.Text(input))
                }
                
                // Clean up
                messageReceiver.cancel()
                println("Closing connection...")
            }
        } catch (e: Exception) {
            println("Connection error: ${e.message}")
        } finally {
            client.close()
        }
    }
    
    suspend fun sendSingleMessage(message: String, host: String = "localhost", port: Int = 9004, path: String = "/websocket") {
        try {
            client.webSocket(
                method = HttpMethod.Get,
                host = host,
                port = port,
                path = path
            ) {
                println("Connected, sending message: $message")
                send(Frame.Text(message))
                
                // Wait for response
                val response = incoming.receive()
                if (response is Frame.Text) {
                    println("Server response: ${response.readText()}")
                }
            }
        } catch (e: Exception) {
            println("Error: ${e.message}")
        }
    }
}

fun main() = runBlocking {
    val client = WebSocketKotlinClient()
    
    println("Kotlin WebSocket Client")
    println("1. Interactive mode")
    println("2. Send single message")
    print("Choose option (1 or 2): ")
    
    val scanner = Scanner(System.`in`)
    when (scanner.nextLine()) {
        "1" -> {
            client.connect()
        }
        "2" -> {
            print("Enter message: ")
            val message = scanner.nextLine()
            client.sendSingleMessage(message)
        }
        else -> {
            println("Invalid option, starting interactive mode...")
            client.connect()
        }
    }
}

/*
Dependencies needed (build.gradle.kts):

dependencies {
    implementation("io.ktor:ktor-client-core:2.3.4")
    implementation("io.ktor:ktor-client-cio:2.3.4")
    implementation("io.ktor:ktor-client-websockets:2.3.4")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.7.3")
}

To run:
1. Make sure the Kotlin WebSocket server is running
2. kotlinc WebSocketKotlinClient.kt -include-runtime -d client.jar
3. java -jar client.jar

Or with Gradle:
./gradlew run
*/