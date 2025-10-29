// ----------------------- common.hpp -----------------------
// Common protocol definitions for sender and receiver

#ifndef COMMON_HPP
#define COMMON_HPP

#include <cstdint>
#include <vector>
#include <utility>

// Packet types
const uint8_t PKT_FILE_HDR = 1;
const uint8_t PKT_FILE_HDR_ACK = 2;
const uint8_t PKT_DATA = 3;
const uint8_t PKT_IS_BLAST_OVER = 4;
const uint8_t PKT_REC_MISS = 5;

// Maximum filename length
const size_t MAX_FILENAME = 256;

// File header packet
struct FileHdr
{
    uint8_t pkt_type = PKT_FILE_HDR;
    uint64_t file_size;          // Total file size in bytes
    uint32_t record_size;        // Size of each record in bytes
    uint32_t M;                  // Number of records per blast
    char filename[MAX_FILENAME]; // Filename to save on receiver
};

// File header acknowledgment
struct FileHdrAck
{
    uint8_t pkt_type = PKT_FILE_HDR_ACK;
    uint8_t accepted = 1; // 1 = accepted, 0 = rejected
};

// Data packet structure (wire format):
// [PKT_DATA(1)] [num_segments(2)] 
// For each segment: [start_rec(4)] [end_rec(4)] [data...]
// Note: This is just for documentation - actual packet built manually

// IS_BLAST_OVER packet (wire format):
// [PKT_IS_BLAST_OVER(1)] [blast_start(8)] [blast_end(8)]

// REC_MISS packet
struct RecMiss
{
    uint8_t pkt_type = PKT_REC_MISS;
    uint16_t num_ranges;
    std::vector<std::pair<uint32_t, uint32_t>> ranges; // (start, end) pairs
};

#endif // COMMON_HPP