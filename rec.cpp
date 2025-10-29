// ----------------------- receiver.cpp -----------------------
// Compile as: g++ receiver.cpp -o receiver
// Fixed version with proper protocol handling

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#include <fstream>
#include <iostream>
#include <vector>
#include <unordered_set>
#include <ctime>
#include <sstream>
#include <cstring>
#include "common.hpp"

std::ofstream log_f;

// Utility: timestamped log
void log_event(const std::string &msg)
{
    time_t now = time(nullptr);
    char tbuf[32];
    strftime(tbuf, sizeof(tbuf), "%Y-%m-%d %H:%M:%S", localtime(&now));
    std::string full = "[" + std::string(tbuf) + "] " + msg + "\n";
    std::cout << full;
    if (log_f.is_open())
        log_f << full;
}

int main(int argc, char **argv)
{
    if (argc != 2)
    {
        std::cerr << "Usage: " << argv[0] << " <listen_port>\n";
        return 1;
    }

    int port = atoi(argv[1]);
    log_f.open("receiver.log", std::ios::app);
    log_event("=== Receiver starting on port " + std::to_string(port) + " ===");

    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0)
    {
        perror("socket");
        return 1;
    }

    int recv_buf_size = 16 * 1024 * 1024; // 8 MB
    if (setsockopt(sock, SOL_SOCKET, SO_RCVBUF, &recv_buf_size, sizeof(recv_buf_size)) < 0)
    {
        perror("setsockopt SO_RCVBUF");
    }

    sockaddr_in serv{};
    serv.sin_family = AF_INET;
    serv.sin_addr.s_addr = INADDR_ANY;
    serv.sin_port = htons(port);

    if (bind(sock, (sockaddr *)&serv, sizeof(serv)) < 0)
    {
        perror("bind");
        return 1;
    }

    log_event("Receiver bound to port " + std::to_string(port));

    FileHdr last_hdr;
    std::ofstream ofs;
    uint32_t record_size = 0;
    uint64_t total_records = 0;
    std::unordered_set<uint32_t> received_ids;

    while (true)
    {
        uint8_t buf[65535];
        sockaddr_in peer{};
        socklen_t plen = sizeof(peer);
        ssize_t n = recvfrom(sock, buf, sizeof(buf), 0, (sockaddr *)&peer, &plen);
        if (n <= 0)
            continue;

        uint8_t type = buf[0];
        std::ostringstream msg;
        msg << "Received packet type " << (int)type << " (" << n << " bytes)";
        log_event(msg.str());

        if (type == PKT_FILE_HDR)
        {
            FileHdr hdr;
            size_t offset = 1;
            uint64_t net_filesz;
            memcpy(&net_filesz, buf + offset, 8);
            offset += 8;
            hdr.file_size = be64toh(net_filesz);

            uint32_t net_rec;
            memcpy(&net_rec, buf + offset, 4);
            offset += 4;
            hdr.record_size = ntohl(net_rec);

            uint32_t net_M;
            memcpy(&net_M, buf + offset, 4);
            offset += 4;
            hdr.M = ntohl(net_M);

            memcpy(hdr.filename, buf + offset, MAX_FILENAME);
            last_hdr = hdr;
            record_size = hdr.record_size;
            total_records = (hdr.file_size + record_size - 1) / record_size;

            std::string outname = std::string("received_") + hdr.filename;
            ofs.open(outname, std::ios::binary | std::ios::out);
            if (!ofs)
            {
                log_event("Error: Cannot open output file " + outname);
                // Send negative ACK
                uint8_t ackbuf[2] = {PKT_FILE_HDR_ACK, 0};
                sendto(sock, ackbuf, sizeof(ackbuf), 0, (sockaddr *)&peer, plen);
                continue;
            }

            log_event("Opened output file: " + outname);

            // Pre-allocate file with padding
            uint64_t file_total_size = total_records * record_size;
            ofs.seekp(file_total_size - 1);
            ofs.write("\0", 1);
            ofs.flush();

            FileHdrAck ack;
            uint8_t ackbuf[2] = {ack.pkt_type, ack.accepted};
            sendto(sock, ackbuf, sizeof(ackbuf), 0, (sockaddr *)&peer, plen);

            log_event("Sent FILE_HDR_ACK. Expecting total records: " + std::to_string(total_records));
        }
        else if (type == PKT_DATA)
        {
            size_t offset = 1;
            if (n < (ssize_t)(offset + 2))
            {
                log_event("Error: PKT_DATA too short for num_segments");
                continue;
            }

            uint16_t net_numseg;
            memcpy(&net_numseg, buf + offset, 2);
            offset += 2;
            uint16_t numseg = ntohs(net_numseg);
            // log_event("PKT_DATA: num_segments = " + std::to_string(numseg));

            for (uint16_t si = 0; si < numseg; ++si)
            {
                if (n < (ssize_t)(offset + 8))
                {
                    log_event("Error: PKT_DATA too short for segment header");
                    break;
                }

                uint32_t net_start, net_end;
                memcpy(&net_start, buf + offset, 4);
                memcpy(&net_end, buf + offset + 4, 4);
                offset += 8;
                uint32_t start = ntohl(net_start);
                uint32_t end = ntohl(net_end);
                uint32_t count = (end >= start) ? (end - start + 1) : 0;

                std::ostringstream seginfo;
                seginfo << "Segment " << si + 1 << ": Records " << start << "–" << end
                        << " (" << count << " records)";
                log_event(seginfo.str());

                for (uint32_t i = 0; i < count; ++i)
                {
                    uint32_t recid = start + i;
                    ssize_t payload_left = n - (ssize_t)offset;
                    if (payload_left <= 0)
                    {
                        log_event("Warning: packet ended early while expecting record " + std::to_string(recid));
                        break;
                    }

                    // Always write exactly record_size bytes (padding with zeros if needed)
                    size_t to_write = std::min<size_t>(record_size, (size_t)payload_left);

                    ofs.seekp((uint64_t)(recid - 1) * record_size, std::ios::beg);
                    ofs.write(reinterpret_cast<char *>(buf + offset), to_write);

                    // If we got less than record_size, pad with zeros
                    if (to_write < record_size)
                    {
                        std::vector<uint8_t> zeros(record_size - to_write, 0);
                        ofs.write(reinterpret_cast<char *>(zeros.data()), zeros.size());
                    }

                    ofs.flush();
                    received_ids.insert(recid);
                    offset += to_write;
                }
            }
        }
        else if (type == PKT_IS_BLAST_OVER)
        {
            if (n < 17)
            {
                log_event("Error: IS_BLAST_OVER too short");
                continue;
            }

            uint64_t net_start64, net_end64;
            memcpy(&net_start64, buf + 1, 8);
            memcpy(&net_end64, buf + 9, 8);
            uint64_t blast_start = be64toh(net_start64);
            uint64_t blast_end = be64toh(net_end64);

            std::ostringstream blinfo;
            blinfo << "Received IS_BLAST_OVER for range " << blast_start << "–" << blast_end;
            log_event(blinfo.str());

            // Find missing records in THIS blast only
            std::vector<std::pair<uint32_t, uint32_t>> miss_ranges;
            uint32_t start_missing = 0;
            bool in_missing = false;

            for (uint64_t rec = blast_start; rec <= blast_end; ++rec)
            {
                if (received_ids.find((uint32_t)rec) == received_ids.end())
                {
                    if (!in_missing)
                    {
                        start_missing = (uint32_t)rec;
                        in_missing = true;
                    }
                }
                else
                {
                    if (in_missing)
                    {
                        miss_ranges.emplace_back(start_missing, (uint32_t)(rec - 1));
                        in_missing = false;
                    }
                }
            }
            if (in_missing)
                miss_ranges.emplace_back(start_missing, (uint32_t)blast_end);

            RecMiss miss;
            miss.num_ranges = miss_ranges.size();
            miss.ranges = miss_ranges;

            size_t buf_len = 1 + 2 + miss_ranges.size() * 8;
            std::vector<uint8_t> missbuf(buf_len);
            size_t off = 0;
            missbuf[off++] = miss.pkt_type;
            uint16_t net_n = htons(miss.num_ranges);
            memcpy(&missbuf[off], &net_n, 2);
            off += 2;

            for (auto &r : miss_ranges)
            {
                uint32_t net_s = htonl(r.first), net_e = htonl(r.second);
                memcpy(&missbuf[off], &net_s, 4);
                memcpy(&missbuf[off + 4], &net_e, 4);
                off += 8;
            }

            sendto(sock, missbuf.data(), missbuf.size(), 0, (sockaddr *)&peer, plen);
            log_event("Sent REC_MISS with " + std::to_string(miss.num_ranges) + " missing ranges.");

            if (!miss_ranges.empty())
            {
                for (auto &r : miss_ranges)
                {
                    std::ostringstream rangeinfo;
                    rangeinfo << "  Missing range: " << r.first << "–" << r.second;
                    log_event(rangeinfo.str());
                }
            }
            else
            {
                log_event("Blast " + std::to_string(blast_start) + "–" + std::to_string(blast_end) + " complete!");

                // Check if entire file is complete
                if (blast_end >= total_records)
                {
                    log_event("File transfer complete! Received all " + std::to_string(total_records) + " records.");
                    ofs.flush();
                    ofs.close();
                    close(sock);
                    log_event("Receiver shutting down.");
                    log_f.close();
                    return 0;
                }
                // Clear received_ids for next blast
                received_ids.clear();
            }

        }
    }

    close(sock);
    log_f.close();
    return 0;
}