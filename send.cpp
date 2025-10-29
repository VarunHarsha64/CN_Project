// ----------------------- sender.cpp -----------------------
// Compile as: g++ sender.cpp -o sender
// Fixed version with proper retransmission handling and logging

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <fstream>
#include <iostream>
#include <vector>
#include <algorithm>
#include <cstring>

#include "common.hpp"

// Global statistics structure
struct TransferStats {
    uint64_t total_retransmissions = 0;
    uint64_t total_packets_sent = 0;
    uint64_t blast_retransmissions = 0;
    
    void reset_blast_stats() {
        blast_retransmissions = 0;
    }
    
    void print_stats() {
        std::cout << "\n=== Transfer Statistics ===\n";
        std::cout << "Total packets sent: " << total_packets_sent << "\n";
        std::cout << "Total retransmissions: " << total_retransmissions << "\n";
        if (total_packets_sent > 0) {
            double retrans_rate = (100.0 * total_retransmissions) / total_packets_sent;
            std::cout << "Retransmission rate: " << retrans_rate << "%\n";
        }
        std::cout << "===========================\n";
    }
};

TransferStats g_stats;

int send_all_filehdr(int sockfd, const sockaddr_in &peer, const FileHdr &hdr, int timeout_sec, int max_retries)
{
    uint8_t buf[1 + 8 + 4 + 4 + MAX_FILENAME];
    size_t offset = 0;
    buf[offset++] = hdr.pkt_type;
    uint64_t net_filesz = htobe64(hdr.file_size);
    memcpy(buf + offset, &net_filesz, 8);
    offset += 8;
    uint32_t net_rec = htonl(hdr.record_size);
    memcpy(buf + offset, &net_rec, 4);
    offset += 4;
    uint32_t net_M = htonl(hdr.M);
    memcpy(buf + offset, &net_M, 4);
    offset += 4;
    memcpy(buf + offset, hdr.filename, MAX_FILENAME);
    offset += MAX_FILENAME;

    int retries = 0;
    socklen_t plen = sizeof(peer);
    while (retries <= max_retries)
    {
        std::cout << "Sending FILE_HDR (attempt " << (retries + 1) << "/" << (max_retries + 1) << ")\n";
        ssize_t s = sendto(sockfd, buf, offset, 0, (const sockaddr *)&peer, plen);
        if (s < 0)
        {
            perror("sendto");
            return -1;
        }

        // Wait for ACK
        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(sockfd, &rfds);
        timeval tv;
        tv.tv_sec = timeout_sec;
        tv.tv_usec = 0;
        int rv = select(sockfd + 1, &rfds, nullptr, nullptr, &tv);
        if (rv > 0 && FD_ISSET(sockfd, &rfds))
        {
            uint8_t ackbuf[2];
            ssize_t rn = recvfrom(sockfd, ackbuf, sizeof(ackbuf), 0, nullptr, nullptr);
            if (rn >= 2 && ackbuf[0] == PKT_FILE_HDR_ACK && ackbuf[1] == 1)
            {
                std::cout << "Received FILE_HDR_ACK (accepted)\n";
                return 0; // success
            }
            else
            {
                std::cerr << "Received non-ack or negative acknowledgment\n";
            }
        }
        else if (rv == 0)
        {
            std::cerr << "Timeout waiting for FILE_HDR_ACK\n";
        }
        else
        {
            perror("select");
        }

        retries++;
    }
    std::cerr << "Max retries reached for FILE_HDR, aborting handshake\n";
    return -2;
}

bool wait_for_rec_miss(int sock, std::vector<std::pair<uint32_t, uint32_t>> &miss_ranges,
                       int timeout_sec, uint64_t expected_blast_start, uint64_t expected_blast_end)
{
    sockaddr_in from{};
    socklen_t fromlen = sizeof(from);
    fd_set rfds;
    timeval tv;
    std::vector<uint8_t> buf(65535);

    FD_ZERO(&rfds);
    FD_SET(sock, &rfds);
    tv.tv_sec = timeout_sec;
    tv.tv_usec = 0;

    int rv = select(sock + 1, &rfds, nullptr, nullptr, &tv);
    if (rv == 0)
    {
        std::cerr << "Timeout waiting for REC_MISS - assuming network issue, retrying...\n";
        return false; // timeout - should retry
    }
    if (rv < 0)
    {
        perror("select");
        return false;
    }

    ssize_t n = recvfrom(sock, buf.data(), buf.size(), 0, (sockaddr *)&from, &fromlen);
    if (n <= 0)
    {
        std::cerr << "Error receiving REC_MISS\n";
        return false;
    }

    uint8_t pkt_type = buf[0];
    if (pkt_type != PKT_REC_MISS)
    {
        std::cout << "Ignoring non-REC_MISS packet type " << (int)pkt_type << "\n";
        return false;
    }

    if (n < 3)
    {
        std::cerr << "REC_MISS packet too short\n";
        return false;
    }

    uint16_t num_ranges = ntohs(*(uint16_t *)(buf.data() + 1));
    size_t offset = 3;

    std::cout << "Received REC_MISS: " << num_ranges << " missing ranges\n";

    miss_ranges.clear();
    for (int i = 0; i < num_ranges; ++i)
    {
        if (offset + 8 > (size_t)n)
            break;
        uint32_t start = ntohl(*(uint32_t *)(buf.data() + offset));
        uint32_t end = ntohl(*(uint32_t *)(buf.data() + offset + 4));
        offset += 8;

        // Only handle ranges within expected blast
        if (end < expected_blast_start || start > expected_blast_end)
            continue;

        start = std::max<uint32_t>(start, expected_blast_start);
        end = std::min<uint32_t>(end, expected_blast_end);

        miss_ranges.emplace_back(start, end);
        std::cout << "  Missing: " << start << "–" << end << "\n";
    }

    return true; // successfully received REC_MISS
}

void send_records(int sock, const sockaddr_in &peer, std::ifstream &infile,
                  uint64_t filesize, uint32_t rec_size,
                  uint32_t start_rec, uint32_t end_rec, bool is_retransmission = false)
{
    std::cout << (is_retransmission ? "RETRANSMITTING" : "Sending") 
              << " records " << start_rec << "–" << end_rec << "\n";

    std::vector<uint8_t> record_buf(rec_size);

    // Send in packets of up to 16 records each
    for (uint32_t pkt_start = start_rec; pkt_start <= end_rec; pkt_start += 16)
    {
        uint32_t pkt_end = std::min(pkt_start + 15, end_rec);

        // Build a data packet
        std::vector<uint8_t> packet;
        packet.reserve(1 + 2 + 8 + (size_t)(pkt_end - pkt_start + 1) * rec_size);

        packet.push_back(PKT_DATA);

        // Add segment header: (num_segments = 1)
        uint16_t num_segments = htons(1);
        packet.insert(packet.end(),
                      reinterpret_cast<uint8_t *>(&num_segments),
                      reinterpret_cast<uint8_t *>(&num_segments) + 2);

        uint32_t st_net = htonl(pkt_start);
        uint32_t en_net = htonl(pkt_end);
        packet.insert(packet.end(), reinterpret_cast<uint8_t *>(&st_net),
                      reinterpret_cast<uint8_t *>(&st_net) + 4);
        packet.insert(packet.end(), reinterpret_cast<uint8_t *>(&en_net),
                      reinterpret_cast<uint8_t *>(&en_net) + 4);

        // Append the actual data
        for (uint32_t rec = pkt_start; rec <= pkt_end; ++rec)
        {
            uint64_t rec_offset = (uint64_t)(rec - 1) * rec_size;
            uint64_t bytes_remaining = (filesize > rec_offset) ? (filesize - rec_offset) : 0;
            size_t want = (size_t)std::min<uint64_t>(rec_size, bytes_remaining);

            if (want == 0)
            {
                // Pad with zeros if beyond file
                std::vector<uint8_t> zeros(rec_size, 0);
                packet.insert(packet.end(), zeros.begin(), zeros.end());
            }
            else
            {
                infile.seekg(rec_offset, std::ios::beg);
                infile.read(reinterpret_cast<char *>(record_buf.data()), want);
                std::streamsize got = infile.gcount();

                if (got > 0)
                {
                    packet.insert(packet.end(), record_buf.data(), record_buf.data() + (size_t)got);

                    // Pad if we got less than record_size
                    if ((size_t)got < rec_size)
                    {
                        std::vector<uint8_t> zeros(rec_size - (size_t)got, 0);
                        packet.insert(packet.end(), zeros.begin(), zeros.end());
                    }
                }
                else
                {
                    // Error reading, pad with zeros
                    std::vector<uint8_t> zeros(rec_size, 0);
                    packet.insert(packet.end(), zeros.begin(), zeros.end());
                }
            }
        }

        // Send the packet
        ssize_t sent = sendto(sock, packet.data(), packet.size(), 0,
                              (sockaddr *)&peer, sizeof(peer));
        if (sent < 0)
            perror("sendto data");
        
        // Update statistics
        g_stats.total_packets_sent++;
        if (is_retransmission) {
            g_stats.total_retransmissions++;
            g_stats.blast_retransmissions++;
        }
    }
}

bool handle_blast_with_retransmissions(int sock, const sockaddr_in &peer, std::ifstream &infile,
                                       uint64_t filesize, uint32_t rec_size,
                                       uint64_t blast_start, uint64_t blast_end,
                                       int max_retransmit_attempts)
{
    std::cout << "\n=== Starting blast " << blast_start << "–" << blast_end << " ===\n";
    
    g_stats.reset_blast_stats();

    // Initial transmission
    send_records(sock, peer, infile, filesize, rec_size, blast_start, blast_end, false);

    // Send IS_BLAST_OVER
    uint8_t overbuf[1 + 8 + 8];
    overbuf[0] = PKT_IS_BLAST_OVER;
    uint64_t st_net64 = htobe64(blast_start);
    uint64_t en_net64 = htobe64(blast_end);
    memcpy(overbuf + 1, &st_net64, 8);
    memcpy(overbuf + 9, &en_net64, 8);

    std::cout << "Sent IS_BLAST_OVER for blast " << blast_start << "–" << blast_end << "\n";
    ssize_t s = sendto(sock, overbuf, sizeof(overbuf), 0, (sockaddr *)&peer, sizeof(peer));
    if (s < 0)
    {
        perror("sendto IS_BLAST_OVER");
        return false;
    }

    // Retransmission loop
    int attempt = 0;
    while (attempt < max_retransmit_attempts)
    {
        std::vector<std::pair<uint32_t, uint32_t>> miss_ranges;

        if (!wait_for_rec_miss(sock, miss_ranges, 5, blast_start, blast_end))
        {
            attempt++;
            std::cerr << "Failed to receive valid REC_MISS (attempt " << attempt
                      << "/" << max_retransmit_attempts << ")\n";

            // Resend IS_BLAST_OVER to prompt receiver
            sendto(sock, overbuf, sizeof(overbuf), 0, (sockaddr *)&peer, sizeof(peer));
            continue;
        }

        if (miss_ranges.empty())
        {
            std::cout << "Blast " << blast_start << "–" << blast_end << " COMPLETE (no missing records)\n";
            std::cout << "  Retransmitted packets in this blast: " << g_stats.blast_retransmissions << "\n";
            return true;
        }

        // Retransmit missing ranges
        std::cout << "Retransmitting " << miss_ranges.size() << " missing ranges...\n";
        for (auto &range : miss_ranges)
        {
            send_records(sock, peer, infile, filesize, rec_size, range.first, range.second, true);
        }

        // Send IS_BLAST_OVER again after retransmission
        std::cout << "Sent IS_BLAST_OVER after retransmission\n";
        sendto(sock, overbuf, sizeof(overbuf), 0, (sockaddr *)&peer, sizeof(peer));

        attempt = 0; // Reset attempt counter since we got a valid REC_MISS
    }

    std::cerr << "ERROR: Max retransmit attempts reached for blast "
              << blast_start << "–" << blast_end << "\n";
    return false;
}

int main(int argc, char **argv)
{
    if (argc != 6)
    {
        std::cerr << "Usage: " << argv[0] << " <receiver_ip> <receiver_port> <input_file> <record_size> <M>\n";
        return 1;
    }
    const char *recv_ip = argv[1];
    int recv_port = atoi(argv[2]);
    const char *in_file = argv[3];
    uint32_t rec_size = (uint32_t)atoi(argv[4]);
    uint32_t M = (uint32_t)atoi(argv[5]);

    std::ifstream ifs(in_file, std::ios::binary | std::ios::ate);
    if (!ifs)
    {
        std::cerr << "Cannot open input file\n";
        return 1;
    }
    uint64_t filesize = (uint64_t)ifs.tellg();
    ifs.close();

    std::cout << "File size: " << filesize << " bytes\n";
    std::cout << "Record size: " << rec_size << " bytes\n";
    std::cout << "Blast size (M): " << M << " records\n";

    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0)
    {
        perror("socket");
        return 1;
    }

    sockaddr_in peer{};
    peer.sin_family = AF_INET;
    peer.sin_port = htons(recv_port);
    if (inet_pton(AF_INET, recv_ip, &peer.sin_addr) <= 0)
    {
        perror("inet_pton");
        return 1;
    }

    FileHdr hdr;
    hdr.pkt_type = PKT_FILE_HDR;
    hdr.file_size = filesize;
    hdr.record_size = rec_size;
    hdr.M = M;
    strncpy(hdr.filename, in_file, MAX_FILENAME - 1);
    hdr.filename[MAX_FILENAME - 1] = '\0';

    std::cout << "\n=== Phase 1: Handshake ===\n";
    int rc = send_all_filehdr(sock, peer, hdr, 2 /*timeout_sec*/, 5 /*max_retries*/);
    if (rc != 0)
    {
        std::cerr << "Handshake failed\n";
        close(sock);
        return 1;
    }

    std::cout << "Handshake successful!\n";

    std::ifstream infile(in_file, std::ios::binary);
    if (!infile)
    {
        std::cerr << "Cannot reopen input file for reading.\n";
        close(sock);
        return 1;
    }

    uint64_t total_records = (filesize + rec_size - 1) / rec_size;
    std::cout << "Total records to send: " << total_records << "\n";

    std::cout << "\n=== Phase 2: Data Transfer ===\n";

    uint64_t record_id = 1;
    while (record_id <= total_records)
    {
        uint64_t blast_start = record_id;
        uint64_t blast_end = std::min(record_id + M - 1, total_records);

        if (!handle_blast_with_retransmissions(sock, peer, infile, filesize, rec_size,
                                               blast_start, blast_end, 10))
        {
            std::cerr << "Failed to complete blast " << blast_start << "–" << blast_end << "\n";
            close(sock);
            return 1;
        }

        record_id = blast_end + 1;
    }

    std::cout << "\n=== Transfer Complete ===\n";
    std::cout << "Successfully sent all " << total_records << " records!\n";
    
    g_stats.print_stats();

    close(sock);
    return 0;
}