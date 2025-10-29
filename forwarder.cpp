// ----------------------- forwarder.cpp -----------------------
// Compile as: g++ -std=c++11 -Wall -o forwarder forwarder.cpp
// UDP forwarder with configurable packet loss for testing

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <iostream>
#include <cstring>
#include <cstdlib>
#include <ctime>
#include <map>

struct Endpoint
{
    sockaddr_in addr;
    socklen_t len;
    
    Endpoint() : len(sizeof(addr))
    {
        memset(&addr, 0, sizeof(addr));
    }
    
    bool operator<(const Endpoint &other) const
    {
        if (addr.sin_addr.s_addr != other.addr.sin_addr.s_addr)
            return addr.sin_addr.s_addr < other.addr.sin_addr.s_addr;
        return addr.sin_port < other.addr.sin_port;
    }
    
    bool is_valid() const
    {
        return addr.sin_port != 0;
    }
};

std::string endpoint_to_string(const Endpoint &ep)
{
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &ep.addr.sin_addr, ip, sizeof(ip));
    return std::string(ip) + ":" + std::to_string(ntohs(ep.addr.sin_port));
}

int main(int argc, char **argv)
{
    if (argc != 4)
    {
        std::cerr << "Usage: " << argv[0] << " <listen_port> <target_ip> <target_port>\n";
        std::cerr << "Example: " << argv[0] << " 8000 127.0.0.1 9000\n";
        std::cerr << "\nForwarder will:\n";
        std::cerr << "  - Listen on <listen_port>\n";
        std::cerr << "  - Forward packets to <target_ip>:<target_port>\n";
        std::cerr << "  - Forward replies back to original sender\n";
        std::cerr << "  - Drop packets randomly based on loss rate\n";
        return 1;
    }

    int listen_port = atoi(argv[1]);
    const char *target_ip = argv[2];
    int target_port = atoi(argv[3]);

    // Get packet loss percentage from environment or use default
    const char *loss_env = getenv("LOSS_RATE");
    double loss_rate = loss_env ? atof(loss_env) : 10.0;
    if (loss_rate < 0.0) loss_rate = 0.0;
    if (loss_rate > 100.0) loss_rate = 100.0;

    std::cout << "=== UDP Forwarder with Packet Loss ===\n";
    std::cout << "Listen port: " << listen_port << "\n";
    std::cout << "Target: " << target_ip << ":" << target_port << "\n";
    std::cout << "Packet loss rate: " << loss_rate << "%\n";
    std::cout << "=====================================\n\n";

    srand(time(nullptr));

    // Create socket
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0)
    {
        perror("socket");
        return 1;
    }

    // Bind to listen port
    sockaddr_in listen_addr{};
    listen_addr.sin_family = AF_INET;
    listen_addr.sin_addr.s_addr = INADDR_ANY;
    listen_addr.sin_port = htons(listen_port);

    if (bind(sock, (sockaddr *)&listen_addr, sizeof(listen_addr)) < 0)
    {
        perror("bind");
        return 1;
    }

    // Set up target endpoint
    Endpoint target;
    target.addr.sin_family = AF_INET;
    target.addr.sin_port = htons(target_port);
    if (inet_pton(AF_INET, target_ip, &target.addr.sin_addr) <= 0)
    {
        perror("inet_pton");
        return 1;
    }

    std::cout << "Forwarder ready. Waiting for packets...\n\n";

    // Track clients (sender -> receiver mapping)
    std::map<Endpoint, Endpoint> client_map;
    Endpoint sender_endpoint;
    
    uint64_t total_packets = 0;
    uint64_t dropped_packets = 0;
    uint64_t forwarded_packets = 0;

    uint8_t buf[65535];

    while (true)
    {
        Endpoint from;
        ssize_t n = recvfrom(sock, buf, sizeof(buf), 0, 
                            (sockaddr *)&from.addr, &from.len);
        if (n <= 0)
            continue;

        total_packets++;

        // Determine direction and destination
        bool from_sender = false;
        Endpoint dest;

        if (from.addr.sin_addr.s_addr == target.addr.sin_addr.s_addr &&
            from.addr.sin_port == target.addr.sin_port)
        {
            // Packet from target (receiver) -> forward to sender
            from_sender = false;
            if (sender_endpoint.is_valid())
            {
                dest = sender_endpoint;
            }
            else
            {
                std::cerr << "Warning: Received packet from target but no sender known yet\n";
                continue;
            }
        }
        else
        {
            // Packet from sender -> forward to target
            from_sender = true;
            sender_endpoint = from;
            dest = target;
        }

        // Decide whether to drop this packet
        double rand_val = (rand() % 10000) / 100.0;
        bool should_drop = (rand_val < loss_rate);

        if (should_drop)
        {
            dropped_packets++;
            std::cout << "[DROP] " << (from_sender ? "Sender->Receiver" : "Receiver->Sender")
                     << " | Packet #" << total_packets << " | " << n << " bytes | "
                     << "Loss: " << dropped_packets << "/" << total_packets 
                     << " (" << (100.0 * dropped_packets / total_packets) << "%)\n";
        }
        else
        {
            // Forward the packet
            ssize_t sent = sendto(sock, buf, n, 0, 
                                (sockaddr *)&dest.addr, dest.len);
            if (sent < 0)
            {
                perror("sendto");
            }
            else
            {
                forwarded_packets++;
                std::cout << "[FWD]  " << (from_sender ? "Sender->Receiver" : "Receiver->Sender")
                         << " | Packet #" << total_packets << " | " << n << " bytes | "
                         << "Loss: " << dropped_packets << "/" << total_packets
                         << " (" << (100.0 * dropped_packets / total_packets) << "%)\n";
            }
        }
    }

    close(sock);
    return 0;
}