#include "p2p/stun/stun.h"
namespace p2p {

using Bytes = std::vector<std::byte>;
static void Put(Bytes& b, unsigned v) {
  b.push_back(std::byte(v >> 8));
  b.push_back(std::byte(v & 255));
}

static unsigned Get(base::ConstBuffer b, size_t i) {
  return std::to_integer<unsigned>(b[i]) * 256 +
         std::to_integer<unsigned>(b[i + 1]);
}

static void Endpoint(Bytes& b, unsigned type, Address a) {
  unsigned n = a.host().IsIPv4() ? 4 : 16;
  bool mask = type == 32;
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

Bytes Encode(const Message& m) {
  Bytes b;
  Put(b, m.response ? 0x101 : 1);
  Put(b, 0);
  Put(b, 0x2112);
  Put(b, 0xa442);
  b.insert(b.end(), m.id.begin(), m.id.end());
  if (m.change) {
    Put(b, 3);
    Put(b, 4);
    Put(b, 0);
    Put(b, m.change);
  }
  if (m.mapped) {
    Endpoint(b, 32, *m.mapped);
  }
  if (m.origin) {
    Endpoint(b, 0x802b, *m.origin);
  }
  if (m.other) {
    Endpoint(b, 0x802c, *m.other);
  }
  // The length excludes the fixed header. The supported attributes fit in
  // the low byte, so the high byte written above stays zero.
  b[3] = std::byte(b.size() - 20);
  return b;
}

std::optional<Message> Decode(base::ConstBuffer b) {
  if (b.size() < 20 || b.size() % 4 || Get(b, 2) + 20 != b.size() ||
      Get(b, 4) != 0x2112 || Get(b, 6) != 0xa442 ||
      (Get(b, 0) != 1 && Get(b, 0) != 257)) {
    return {};
  }
  Message m;
  m.response = Get(b, 0) == 257;
  std::copy_n(b.begin() + 8, 12, m.id.begin());
  std::optional<Address> plain;
  bool changed = false;
  for (size_t pos = 20; pos < b.size();) {
    auto t = Get(b, pos), n = Get(b, pos + 2);
    size_t p = pos + 4;
    // Attribute lengths exclude padding. Advance to the next 32-bit boundary
    // and check the padded extent before reading any value bytes.
    pos = p + ((n + 3) & ~3u);
    if (pos > b.size()) {
      return {};
    }
    if (t == 3) {
      if (changed || m.response || n != 4 || Get(b, p) ||
          (Get(b, p + 2) & ~6u)) {
        return {};
      }
      changed = true;
      m.change = Get(b, p + 2);
    } else if (t == 1 || t == 32 || t == 0x802b || t == 0x802c) {
      if (!m.response || (n != 8 && n != 20) || Get(b, p) != (n == 8 ? 1 : 2)) {
        return {};
      }
      unsigned char raw[16]{};
      for (unsigned i = 0; i < n - 4; i++) {
        raw[i] = std::to_integer<unsigned char>(
            b[p + 4 + i] ^ (t == 32 ? b[4 + i] : std::byte{}));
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
      auto& out = t == 1        ? plain
                  : t == 32     ? m.mapped
                  : t == 0x802b ? m.origin
                                : m.other;
      auto port = Get(b, p + 2) ^ (t == 32 ? 0x2112 : 0);
      if (out || !port || host == base::IpAddress::Any4() ||
          host == base::IpAddress::Any6()) {
        return {};
      }
      out = Address(host, static_cast<uint16_t>(port));
    } else if (t < 0x8000 && t != 6 && t != 8 && t != 0x24 && t != 0x25 &&
               t != 0x26) {
      return {};
    }
  }
  // Prefer XOR-MAPPED-ADDRESS regardless of the order of the two attributes.
  if (!m.mapped) {
    m.mapped = plain;
  }
  if (m.response && !m.mapped) {
    return {};
  }
  return m;
}
}  // namespace p2p
