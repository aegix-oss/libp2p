#include "p2p/stun/codec_internal.h"

#include <algorithm>

#include <cstdint>

namespace p2p {

constexpr uint16_t kChangeRequest = 0x0003;
constexpr uint16_t kErrorCode = 0x0009;
constexpr uint16_t kUnknownAttributes = 0x000A;
constexpr uint16_t kMappedAddress = 0x0001;
constexpr uint16_t kXorMappedAddress = 0x0020;
constexpr uint16_t kResponseOrigin = 0x802B;
constexpr uint16_t kOtherAddress = 0x802C;
constexpr uint16_t kSoftware = 0x8022;
constexpr uint16_t kFingerprint = 0x8028;

// STUN Binding wire layout in the UDP payload (network byte order).
// The header uses 32-bit rows. Message offsets are in bytes.
//
//           0               8              16              24             31
//           +---------------+---------------+---------------+---------------+
//        0  | Message type                  | Message length (body only)    |
//           +---------------+---------------+---------------+---------------+
//        4  | Magic cookie = 0x2112A442                                     |
//           +---------------------------------------------------------------+
//        8  |                                                               |
//       12  | Transaction ID (96 bits, echoed in the response)              |
//       16  |                                                               |
//           +---------------------------------------------------------------+
//       20  | First attribute, if present ...                               |
//           +---------------------------------------------------------------+
//
// Type 0x0001 is a Binding request, 0x0101 a success response. Message length
// includes all attribute headers and padding but excludes the 20-byte header.
//
// Attribute layout (offsets relative to the attribute start, pos in Decode):
//
//           +-------------------------------+-------------------------------+
//       +0  | Attribute type                | Value length n (no padding)   |
//           +-------------------------------+-------------------------------+
//       +4  | Value (n bytes) ... followed by 0 to 3 bytes of padding       |
//           +---------------------------------------------------------------+
//
// The value starts at p = pos + 4. The next attribute starts at
// p + round_up_to_4(n). Padding is variable and can be absent.
//
// CHANGE-REQUEST (0x0003, n = 4) uses one 32-bit flags word:
//
//           +---------------------------------------------------------+-+-+-+
//       +4  | Reserved (29 zero bits)                                 |I|P|0|
//           +---------------------------------------------------------+-+-+-+
//
// I = change IP (0x04), P = change port (0x02). Both flags give 0x06.
//
// Address attributes (n = 8 for IPv4, 20 for IPv6):
//
//           +---------------+---------------+-------------------------------+
//       +4  | Reserved = 0  | Family: 1 / 2 | Port (16 bits)                |
//           +---------------+---------------+-------------------------------+
//       +8  | IPv4 (4 bytes) or first 4 bytes of IPv6                       |
//           +---------------------------------------------------------------+
//      +12  | Remaining 12 bytes for IPv6 only (three more rows) ...        |
//           +---------------------------------------------------------------+
//
// Only XOR-MAPPED-ADDRESS (0x0020) masks the port and IP. MAPPED-ADDRESS
// (0x0001), RESPONSE-ORIGIN (0x802B) and OTHER-ADDRESS (0x802C)
// carry plain addresses. A request with just CHANGE-REQUEST occupies 28 bytes.
// An IPv4 response with just XOR-MAPPED-ADDRESS occupies 32 bytes.
using Bytes = std::vector<std::byte>;
// Append one unsigned 16-bit field, most significant byte first.
static void Put(Bytes& b, unsigned v) {
  b.push_back(std::byte(v >> 8));
  b.push_back(std::byte(v & 255));
}

// Read a big-endian field without requiring an aligned input buffer.
static unsigned Get(base::ConstBuffer b, size_t i) {
  return std::to_integer<unsigned>(b[i]) * 256 +
         std::to_integer<unsigned>(b[i + 1]);
}

// Write the address TLV. The value length includes the reserved byte, family,
// port and address. All supported address sizes already end on a word boundary.
static void WriteAddressAttribute(Bytes& b, unsigned type, Address a) {
  unsigned n = a.host().IsIPv4() ? 4 : 16;
  bool mask = type == kXorMappedAddress;
  Put(b, type);
  Put(b, n + 4);
  Put(b, n == 4 ? 1 : 2);
  // XOR-MAPPED-ADDRESS masks the port with the cookie's high 16 bits.
  // Starting at byte 4 gives the cookie for IPv4 and the cookie followed
  // by the transaction ID for IPv6.
  Put(b, a.port() ^ (mask ? 0x2112 : 0));
  for (unsigned i = 0; i < n; i++) {
    b.push_back(std::byte(a.host().data()[i]) ^
                (mask ? b[4 + i] : std::byte{}));
  }
}

static void Pad(Bytes& b) {
  while (b.size() % 4) {
    b.push_back(std::byte{});
  }
}

static void WriteError(Bytes& b, const BindingError& error) {
  const auto code = static_cast<unsigned>(error.code);
  Put(b, kErrorCode);
  Put(b, 4 + error.reason.size());
  Put(b, 0);
  Put(b, (code / 100) * 256 + code % 100);
  for (unsigned char c : error.reason) {
    b.push_back(std::byte{c});
  }
  Pad(b);
  if (error.code == ErrorCode::UnknownAttribute) {
    Put(b, kUnknownAttributes);
    Put(b, 2 * error.unknown_attributes.size());
    for (auto t : error.unknown_attributes) {
      Put(b, t);
    }
    Pad(b);
  }
}

// IEEE CRC-32 over the message preceding FINGERPRINT, with the final length
// already in the header. This checksum does not authenticate the peer.
static uint32_t Fingerprint(base::ConstBuffer bytes) {
  uint32_t crc = 0xffffffffu;
  for (auto b : bytes) {
    crc ^= std::to_integer<uint8_t>(b);
    for (int bit = 0; bit < 8; ++bit) {
      crc = (crc >> 1) ^ ((crc & 1) ? 0xedb88320u : 0u);
    }
  }
  return ~crc ^ 0x5354554eu;
}

// Write the fixed header first so address encoding can reuse its mask bytes.
// Backfill the body length once all optional attributes have been appended.
Bytes Encode(const Message& m) {
  Bytes b;
  Put(b, static_cast<uint16_t>(m.type));
  Put(b, 0);
  Put(b, 0x2112);
  Put(b, 0xa442);
  b.insert(b.end(), m.id.begin(), m.id.end());
  if (m.type == MessageType::BindingError) {
    if (!m.error || m.error->reason.size() > 508 ||
        m.error->unknown_attributes.size() > 32760 ||
        (m.error->code == ErrorCode::UnknownAttribute &&
         m.error->unknown_attributes.empty())) {
      return {};
    }
    WriteError(b, *m.error);
  }
  if (m.change != ChangeRequest::None || m.has_change) {
    Put(b, kChangeRequest);
    Put(b, 4);
    Put(b, 0);
    Put(b, static_cast<unsigned>(m.change));
  }
  if (m.mapped) {
    if (m.include_mapped) {
      WriteAddressAttribute(b, kMappedAddress, *m.mapped);
    }
    WriteAddressAttribute(b, kXorMappedAddress, *m.mapped);
  }
  if (m.origin) {
    WriteAddressAttribute(b, kResponseOrigin, *m.origin);
  }
  if (m.other) {
    WriteAddressAttribute(b, kOtherAddress, *m.other);
  }
  if (!m.software.empty()) {
    if (m.software.size() > 508) {
      return {};
    }
    Put(b, kSoftware);
    Put(b, m.software.size());
    for (unsigned char c : m.software) {
      b.push_back(std::byte{c});
    }
    Pad(b);
  }
  const auto length = b.size() - 20 + (m.fingerprint ? 8 : 0);
  if (length > 0xffff) {
    return {};
  }
  b[2] = std::byte(length >> 8);
  b[3] = std::byte(length & 255);
  if (m.fingerprint) {
    auto crc = Fingerprint(b);
    Put(b, kFingerprint);
    Put(b, 4);
    Put(b, crc >> 16);
    Put(b, crc & 0xffff);
  }
  return b;
}

// Validate the complete datagram before walking its attributes. Reject a
// truncated header, inconsistent length, wrong cookie or unsupported type.
static std::optional<Message> Parse(base::ConstBuffer b,
                                    std::optional<BindingError>* issue) {
  if (b.size() < 20 || b.size() % 4 || Get(b, 2) + 20 != b.size() ||
      Get(b, 4) != 0x2112 || Get(b, 6) != 0xa442) {
    return {};
  }
  Message m;
  m.type = static_cast<MessageType>(Get(b, 0));
  const bool request = m.type == MessageType::BindingRequest;
  const bool success = m.type == MessageType::BindingSuccess;
  const bool error = m.type == MessageType::BindingError;
  if ((!request && !success && !error) || (issue && !request)) {
    return {};
  }
  std::copy_n(b.begin() + 8, 12, m.id.begin());
  std::optional<Address> plain;
  std::vector<uint16_t> unknown;
  bool bad_request = false;
  for (size_t pos = 20; pos < b.size();) {
    auto t = Get(b, pos), n = Get(b, pos + 2);
    size_t p = pos + 4;
    // Attribute lengths exclude padding. Advance to the next 32-bit boundary
    // and check the padded extent before reading any value bytes.
    pos = p + ((n + 3) & ~3u);
    if (pos > b.size()) {
      return {};
    }
    // CHANGE-REQUEST is allowed once per request. Only bits 2 and 1 may be set.
    if (t == kChangeRequest) {
      if (!request || m.has_change || n != 4 || Get(b, p) ||
          (Get(b, p + 2) & ~6u)) {
        bad_request = true;
        continue;
      }
      m.has_change = true;
      m.change = static_cast<ChangeRequest>(Get(b, p + 2));
    } else if (t == kFingerprint) {
      if (n != 4 || pos != b.size() ||
          Fingerprint(b.first(p - 4)) != ((Get(b, p) << 16) | Get(b, p + 2))) {
        return {};
      }
      m.fingerprint = true;
    } else if (t == kSoftware) {
      if (n > 508) {
        return {};
      }
      m.software.assign(reinterpret_cast<const char*>(b.data() + p), n);
    } else if (t == kErrorCode) {
      if (!error || m.error || n < 4 || n > 512) {
        return {};
      }
      unsigned cls = std::to_integer<unsigned>(b[p + 2]) & 7;
      unsigned number = std::to_integer<unsigned>(b[p + 3]);
      if (cls < 3 || cls > 6 || number > 99) {
        return {};
      }
      m.error = BindingError{
          static_cast<ErrorCode>(cls * 100 + number),
          std::string(reinterpret_cast<const char*>(b.data() + p + 4), n - 4),
          {}};
    } else if (t == kUnknownAttributes) {
      if (!error || !unknown.empty() || !n || n % 2) {
        return {};
      }
      for (size_t j = 0; j < n; j += 2) {
        unknown.push_back(static_cast<uint16_t>(Get(b, p + j)));
      }
    } else if (t == kMappedAddress || t == kXorMappedAddress ||
               t == kResponseOrigin || t == kOtherAddress) {
      if (!success || (n != 8 && n != 20) || Get(b, p) != (n == 8 ? 1 : 2)) {
        return {};
      }
      // Reverse the mask applied by WriteAddressAttribute. IPv6 uses
      // all 16 bytes of the cookie and transaction ID.
      const bool mask = t == kXorMappedAddress;
      unsigned char raw[16]{};
      for (unsigned i = 0; i < n - 4; i++) {
        raw[i] = std::to_integer<unsigned char>(
            b[p + 4 + i] ^ (mask ? b[4 + i] : std::byte{}));
      }
      base::IpAddress host;
      if (n == 8) {
        in_addr a;
        std::memcpy(&a, raw, 4);
        host = base::IpAddress(a);
      } else {
        in6_addr a;
        std::memcpy(&a, raw, 16);
        host = base::IpAddress(a);
      }
      auto& out = t == kMappedAddress      ? plain
                  : t == kXorMappedAddress ? m.mapped
                  : t == kResponseOrigin   ? m.origin
                                           : m.other;
      auto port = Get(b, p + 2) ^ (mask ? 0x2112 : 0);
      if (out || !port || host == base::IpAddress::Any4() ||
          host == base::IpAddress::Any6()) {
        return {};
      }
      out = Address(host, static_cast<uint16_t>(port));
    } else if (t < 0x8000) {
      if (issue) {
        unknown.push_back(static_cast<uint16_t>(t));
      } else if (t != 6 && t != 8 && t != 0x24 && t != 0x25 && t != 0x26) {
        return {};
      }
    }
  }
  if (bad_request) {
    if (!issue) {
      return {};
    }
    *issue = BindingError{ErrorCode::BadRequest, "Bad Request", {}};
  } else if (issue && !unknown.empty()) {
    *issue = BindingError{ErrorCode::UnknownAttribute, "Unknown Attribute",
                          std::move(unknown)};
  }
  if (error) {
    if (!m.error ||
        (m.error->code == ErrorCode::UnknownAttribute) != !unknown.empty()) {
      return {};
    }
    m.error->unknown_attributes = std::move(unknown);
  }
  // Prefer XOR-MAPPED-ADDRESS regardless of the order of the two attributes.
  m.include_mapped = plain.has_value();
  if (!m.mapped) {
    m.mapped = plain;
  }
  if (success && !m.mapped) {
    return {};
  }
  return m;
}

std::optional<Message> Decode(base::ConstBuffer b) {
  return Parse(b, nullptr);
}

std::optional<Message> detail::DecodeRequest(
    base::ConstBuffer b,
    std::optional<BindingError>& issue) {
  issue.reset();
  return Parse(b, &issue);
}
}  // namespace p2p
