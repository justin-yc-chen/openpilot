#include "selfdrive/pandad/panda.h"

#ifdef __ADCU__
#undef ADCU_USE_UDS // Use unix domain socket

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <stdint.h>
#include <errno.h>

// ipv4 socket connection
#include <netdb.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>

#include <algorithm>
#include <mutex>
#include <vector>
#include <string>

#include <iomanip>  //debug log
#include <iostream> // debug log
#include <sstream>  //debug log
#endif  /* __ADCU__ */

#include <cassert>
#include <stdexcept>
#include <memory>

#include "common/swaglog.h"


static libusb_context *init_usb_ctx() {
  libusb_context *context = nullptr;
  int err = libusb_init(&context);
  if (err != 0) {
    LOGE("libusb initialization error");
    return nullptr;
  }

#if LIBUSB_API_VERSION >= 0x01000106
  libusb_set_option(context, LIBUSB_OPTION_LOG_LEVEL, LIBUSB_LOG_LEVEL_INFO);
#else
  libusb_set_debug(context, 3);
#endif
  return context;
}

PandaUsbHandle::PandaUsbHandle(std::string serial) : PandaCommsHandle(serial) {
  // init libusb
  ssize_t num_devices;
  libusb_device **dev_list = NULL;
  int err = 0;
  ctx = init_usb_ctx();
  if (!ctx) { goto fail; }

  // connect by serial
  num_devices = libusb_get_device_list(ctx, &dev_list);
  if (num_devices < 0) { goto fail; }
  for (size_t i = 0; i < num_devices; ++i) {
    libusb_device_descriptor desc;
    libusb_get_device_descriptor(dev_list[i], &desc);
    if (desc.idVendor == 0xbbaa && desc.idProduct == 0xddcc) {
      int ret = libusb_open(dev_list[i], &dev_handle);
      if (dev_handle == NULL || ret < 0) { goto fail; }

      unsigned char desc_serial[26] = { 0 };
      ret = libusb_get_string_descriptor_ascii(dev_handle, desc.iSerialNumber, desc_serial, std::size(desc_serial));
      if (ret < 0) { goto fail; }

      hw_serial = std::string((char *)desc_serial, ret);
      if (serial.empty() || serial == hw_serial) {
        break;
      }
      libusb_close(dev_handle);
      dev_handle = NULL;
    }
  }
  if (dev_handle == NULL) goto fail;
  libusb_free_device_list(dev_list, 1);
  dev_list = nullptr;

  if (libusb_kernel_driver_active(dev_handle, 0) == 1) {
    libusb_detach_kernel_driver(dev_handle, 0);
  }

  err = libusb_set_configuration(dev_handle, 1);
  if (err != 0) { goto fail; }

  err = libusb_claim_interface(dev_handle, 0);
  if (err != 0) { goto fail; }

  return;

fail:
  if (dev_list != NULL) {
    libusb_free_device_list(dev_list, 1);
  }
  cleanup();
  throw std::runtime_error("Error connecting to panda");
}

PandaUsbHandle::~PandaUsbHandle() {
  std::lock_guard lk(hw_lock);
  cleanup();
  connected = false;
}

void PandaUsbHandle::cleanup() {
  if (dev_handle) {
    libusb_release_interface(dev_handle, 0);
    libusb_close(dev_handle);
  }

  if (ctx) {
    libusb_exit(ctx);
  }
}

std::vector<std::string> PandaUsbHandle::list() {
  static std::unique_ptr<libusb_context, decltype(&libusb_exit)> context(init_usb_ctx(), libusb_exit);
  // init libusb
  ssize_t num_devices;
  libusb_device **dev_list = NULL;
  std::vector<std::string> serials;
  if (!context) { return serials; }

  num_devices = libusb_get_device_list(context.get(), &dev_list);
  if (num_devices < 0) {
    LOGE("libusb can't get device list");
    goto finish;
  }
  for (size_t i = 0; i < num_devices; ++i) {
    libusb_device *device = dev_list[i];
    libusb_device_descriptor desc;
    libusb_get_device_descriptor(device, &desc);
    if (desc.idVendor == 0xbbaa && desc.idProduct == 0xddcc) {
      libusb_device_handle *handle = NULL;
      int ret = libusb_open(device, &handle);
      if (ret < 0) { goto finish; }

      unsigned char desc_serial[26] = { 0 };
      ret = libusb_get_string_descriptor_ascii(handle, desc.iSerialNumber, desc_serial, std::size(desc_serial));
      libusb_close(handle);
      if (ret < 0) { goto finish; }

      serials.push_back(std::string((char *)desc_serial, ret));
    }
  }

finish:
  if (dev_list != NULL) {
    libusb_free_device_list(dev_list, 1);
  }
  return serials;
}

void PandaUsbHandle::handle_usb_issue(int err, const char func[]) {
  LOGE_100("usb error %d \"%s\" in %s", err, libusb_strerror((enum libusb_error)err), func);
  if (err == LIBUSB_ERROR_NO_DEVICE) {
    LOGE("lost connection");
    connected = false;
  }
  // TODO: check other errors, is simply retrying okay?
}

int PandaUsbHandle::control_write(uint8_t bRequest, uint16_t wValue, uint16_t wIndex, unsigned int timeout) {
  int err;
  const uint8_t bmRequestType = LIBUSB_ENDPOINT_OUT | LIBUSB_REQUEST_TYPE_VENDOR | LIBUSB_RECIPIENT_DEVICE;

  if (!connected) {
    return LIBUSB_ERROR_NO_DEVICE;
  }

  std::lock_guard lk(hw_lock);
  do {
    err = libusb_control_transfer(dev_handle, bmRequestType, bRequest, wValue, wIndex, NULL, 0, timeout);
    if (err < 0) handle_usb_issue(err, __func__);
  } while (err < 0 && connected);

  return err;
}

int PandaUsbHandle::control_read(uint8_t bRequest, uint16_t wValue, uint16_t wIndex, unsigned char *data, uint16_t wLength, unsigned int timeout) {
  int err;
  const uint8_t bmRequestType = LIBUSB_ENDPOINT_IN | LIBUSB_REQUEST_TYPE_VENDOR | LIBUSB_RECIPIENT_DEVICE;

  if (!connected) {
    return LIBUSB_ERROR_NO_DEVICE;
  }

  std::lock_guard lk(hw_lock);
  do {
    err = libusb_control_transfer(dev_handle, bmRequestType, bRequest, wValue, wIndex, data, wLength, timeout);
    if (err < 0) handle_usb_issue(err, __func__);
  } while (err < 0 && connected);

  return err;
}

int PandaUsbHandle::bulk_write(unsigned char endpoint, unsigned char* data, int length, unsigned int timeout) {
  int err;
  int transferred = 0;

  if (!connected) {
    return 0;
  }

  std::lock_guard lk(hw_lock);
  do {
    // Try sending can messages. If the receive buffer on the panda is full it will NAK
    // and libusb will try again. After 5ms, it will time out. We will drop the messages.
    err = libusb_bulk_transfer(dev_handle, endpoint, data, length, &transferred, timeout);

    if (err == LIBUSB_ERROR_TIMEOUT) {
      LOGW("Transmit buffer full");
      break;
    } else if (err != 0 || length != transferred) {
      handle_usb_issue(err, __func__);
    }
  } while (err != 0 && connected);

  return transferred;
}

int PandaUsbHandle::bulk_read(unsigned char endpoint, unsigned char* data, int length, unsigned int timeout) {
  int err;
  int transferred = 0;

  if (!connected) {
    return 0;
  }

  std::lock_guard lk(hw_lock);

  do {
    err = libusb_bulk_transfer(dev_handle, endpoint, data, length, &transferred, timeout);

    if (err == LIBUSB_ERROR_TIMEOUT) {
      break; // timeout is okay to exit, recv still happened
    } else if (err == LIBUSB_ERROR_OVERFLOW) {
      comms_healthy = false;
      LOGE_100("overflow got 0x%x", transferred);
    } else if (err != 0) {
      handle_usb_issue(err, __func__);
    }

  } while (err != 0 && connected);

  return transferred;
}

#ifdef __ADCU__
/* PandaSocketHandle implementation */

//TODO:
// 1. check when to set comms_healthy = false;


// Socket-backed comms handle shaped like PandaSpiHandle.
//
// Transport contract (UDS):
//   REQ:  "PSCK" | ver 0x01 | hlen(be16) | dlen(be32) | rlen(be32) | header | data | crc32(payload)
//   RESP: "PSCK" | ver 0x01 | alen(be32) | rlen(be32) | data_ack | data_resp | crc32(payload)
//
// SPI header (payload 'header', little-endian), identical to PandaSpiHandle:
//   struct <BBHH>: SYNC, endpoint, len(data), max_rx_len, then +1B checksum(same algo as PandaSpiHandle)

// ---- config ----
static constexpr char UDS_MAGIC[4] = {'P','S','C','K'};
static constexpr uint8_t UDS_VER = 1;

#ifdef ADCU_USE_UDS
static const char* default_sock_path() {
  const char *p = ::getenv("PANDA_SPI_SOCKET");
  return p ? p : "/tmp/panda_spi.sock";
}
#endif

static inline const char* default_host() {
  const char *p = ::getenv("PANDA_SPI_HOST");
  return p ? p : "127.0.0.1";
}
static inline const char* default_port() {
  const char *p = ::getenv("PANDA_SPI_PORT");
  return p ? p : "13337";
}

std::string host_ = default_host();
std::string port_ = default_port();

// ======= simple debug logging =======
static bool socket_log_enabled() {
  static int v = -1;
  if (v == -1) {
    const char *e = ::getenv("PANDA_SOCKET_DEBUG");
    v = (e && *e && strcmp(e, "0") != 0) ? 1 : 0;
  }
  return v == 1;
}
static void dlog(const char *fmt, ...) {
  if (!socket_log_enabled()) return;
  std::fprintf(stderr, "[PandaSocketHandle] ");
  va_list ap; va_start(ap, fmt);
  std::vfprintf(stderr, fmt, ap);
  va_end(ap);
  std::fputc('\n', stderr);
}
static std::string hex_preview(const uint8_t *data, size_t len, size_t max_bytes = 32) {
  std::ostringstream oss;
  if (len == 0) { oss << "<empty>"; return oss.str(); }
  size_t shown = std::min(len, max_bytes);
  oss << std::hex << std::setfill('0');
  for (size_t i = 0; i < shown; ++i) {
    if (i) oss << ' ';
    oss << std::setw(2) << unsigned(data[i]);
  }
  if (len > shown) oss << " ... (+" << (len - shown) << " bytes)";
  return oss.str();
}

// ---- endian helpers ----
static inline void put_be16(std::vector<uint8_t> &v, uint16_t x) {
  v.push_back(uint8_t((x>>8)&0xFF)); v.push_back(uint8_t(x&0xFF));
}
static inline void put_be32(std::vector<uint8_t> &v, uint32_t x) {
  v.push_back(uint8_t((x>>24)&0xFF)); v.push_back(uint8_t((x>>16)&0xFF));
  v.push_back(uint8_t((x>>8)&0xFF));  v.push_back(uint8_t(x&0xFF));
}
static inline void put_le16(std::vector<uint8_t> &v, uint16_t x) {
  v.push_back(uint8_t(x&0xFF)); v.push_back(uint8_t((x>>8)&0xFF));
}

// ---- socket helpers ----
static bool write_all(int fd, const uint8_t *buf, size_t len) {
  size_t off = 0;
  while (off < len) {
    ssize_t n = ::send(fd, buf + off, len - off, 0);
    if (n < 0) { if (errno == EINTR) continue; return false; }
    off += size_t(n);
  }
  return true;
}
static bool read_n(int fd, uint8_t *buf, size_t len) {
  size_t off = 0;
  while (off < len) {
    ssize_t n = ::recv(fd, buf + off, len - off, 0);
    if (n <= 0) { if (n < 0 && errno == EINTR) continue; return false; }
    off += size_t(n);
  }
  return true;
}

// ---- CRC32 (transport CRC, independent from SPI header checksum) ----
#define CRC32_INITIAL     0
static uint32_t crc32_table[256];
static int crc32_table_init = 0;

static void crc32_init_table(void) {
    uint32_t poly = 0xEDB88320u;
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1) ? (poly ^ (c >> 1)) : (c >> 1);
        }
        crc32_table[i] = c;
    }
    crc32_table_init = 1;
}

// Equivalent to Python: zlib.crc32(data, initial) & 0xFFFFFFFF
uint32_t crc32_py_nozlib(const uint8_t *data, size_t len, uint32_t initial) {
    if (!crc32_table_init) crc32_init_table();

    // Python/zlib default initial is 0 (then zlib internally does crc32(0, NULL, 0)),
    // which is effectively seed = 0xFFFFFFFF followed by final XOR with 0xFFFFFFFF.
    // Using the standard formulation below yields identical results.
    uint32_t c = initial ? ~initial : 0xFFFFFFFFu;

    for (size_t i = 0; i < len; ++i) {
        c = crc32_table[(c ^ data[i]) & 0xFFu] ^ (c >> 8);
    }
    return ~c; // Final XOR to match zlib/Python
}

// ---- SYNC & SPI header checksum ----
// IMPORTANT: replace these with the exact constants/helpers used by PandaSpiHandle.
#ifndef PANDA_SPI_SYNC_VALUE
#define PANDA_SPI_SYNC_VALUE 0xAA  // TODO: set to the real SYNC byte from PandaSpiHandle
#endif
static constexpr uint8_t SYNC = PANDA_SPI_SYNC_VALUE;

// TODO: swap this with PandaSpiHandle's real checksum function (same algorithm!).
static uint8_t panda_spi_header_checksum(const uint8_t *bytes, size_t n) {
  // Example XOR; replace with the actual implementation.
  uint8_t s = 0;
  for (size_t i = 0; i < n; ++i) s ^= bytes[i];
  return s;
}

PandaSocketHandle::PandaSocketHandle(std::string path) : PandaCommsHandle(path) {
  sock_path = path;
  LOGE("[ychia] construct for %s", sock_path.c_str());
  if (open())
    LOGW("[ychia] open!");
  else
    LOGE("[ychia] failed to open!");
}

PandaSocketHandle::~PandaSocketHandle() {
  cleanup();
  connected = false;
}

bool PandaSocketHandle::transfer_locked(uint8_t endpoint,
                     const void *tx, size_t tx_len,
                     uint16_t rx_len,
                     std::vector<uint8_t> &out_ack,
                     std::vector<uint8_t> &out_resp,
                     unsigned int timeout_ms) {
  if (fd < 0 && !open()) return false;

  dlog("xfer(begin): ep=0x%02X tx_len=%zu rx_len=%u timeout=%u",
     endpoint, tx_len, rx_len, timeout_ms);

  // 1) UDS request header
  std::vector<uint8_t> hdr;
  hdr.reserve(4 + 1 + 2 + 4 + 4);
  hdr.insert(hdr.end(), UDS_MAGIC, UDS_MAGIC + 4);
  hdr.push_back(UDS_VER);
  const auto spi_header = make_spi_header(endpoint, uint16_t(tx_len), rx_len);
  put_be16(hdr, uint16_t(spi_header.size()));      // hlen
  put_be32(hdr, uint32_t(tx_len));                 // dlen
  put_be32(hdr, uint32_t(rx_len));                 // rlen

  dlog("xfer: REQ hlen=%u dlen=%u rlen=%u",
       unsigned(spi_header.size()), unsigned(tx_len), unsigned(rx_len));

  // 2) payload
  std::vector<uint8_t> req; req.reserve(hdr.size() + spi_header.size() + tx_len + 4);
  req.insert(req.end(), hdr.begin(), hdr.end());
  const size_t payload_off = req.size();
  req.insert(req.end(), spi_header.begin(), spi_header.end());
  if (tx_len && tx) req.insert(req.end(), (const uint8_t*)tx, (const uint8_t*)tx + tx_len);

  // 3) CRC32 over (header||data)
  const uint32_t tx_crc = crc32_py_nozlib(req.data() + payload_off, spi_header.size() + tx_len, CRC32_INITIAL);
  put_be32(req, tx_crc);

  dlog("xfer: REQ crc32=0x%08X hdr+tx_preview=[%s | %s]",
       tx_crc,
       hex_preview(spi_header.data(), spi_header.size()).c_str(),
       tx_len ? hex_preview(reinterpret_cast<const uint8_t*>(tx), tx_len).c_str() : "<empty>");

  if (!write_all(fd, req.data(), req.size())) return false;

  dlog("xfer: sent %zu bytes", req.size());

  // 4) read response header
  uint8_t rhdr[4 + 1 + 4 + 4];
  if (!read_n(fd, rhdr, sizeof(rhdr))) return false;
  if (::memcmp(rhdr, UDS_MAGIC, 4) != 0 || rhdr[4] != UDS_VER) return false;
  const uint32_t alen = (uint32_t(rhdr[5])<<24) | (uint32_t(rhdr[6])<<16) | (uint32_t(rhdr[7])<<8) | uint32_t(rhdr[8]);
  const uint32_t rlen = (uint32_t(rhdr[9])<<24) | (uint32_t(rhdr[10])<<16) | (uint32_t(rhdr[11])<<8) | uint32_t(rhdr[12]);

  dlog("xfer: RESP alen=%u rlen=%u", unsigned(alen), unsigned(rlen));

  // 5) read payload + CRC, validate, split
  std::vector<uint8_t> body; body.resize(alen + rlen + 4);
  if (!read_n(fd, body.data(), body.size())) return false;
  const uint32_t got_crc = (uint32_t(body[alen+rlen])<<24) | (uint32_t(body[alen+rlen+1])<<16)
                         | (uint32_t(body[alen+rlen+2])<<8) | uint32_t(body[alen+rlen+3]);
  const uint32_t calc_crc = crc32_py_nozlib(body.data(), alen + rlen, CRC32_INITIAL);
  if (got_crc != calc_crc) return false;

  out_ack.assign(body.begin(), body.begin() + alen);
  out_resp.assign(body.begin() + alen, body.begin() + alen + rlen);

  dlog("xfer: ACK %zu bytes [%s]", out_ack.size(),
       hex_preview(out_ack.data(), out_ack.size()).c_str());
  dlog("xfer: RESP %zu bytes [%s]", out_resp.size(),
       hex_preview(out_resp.data(), out_resp.size()).c_str());

  dlog("xfer(end): ok");
  return true;
}

int PandaSocketHandle::control_write(uint8_t request, uint16_t param1, uint16_t param2, unsigned int timeout) {
  std::lock_guard<std::recursive_mutex> lk(hw_lock);

  // For control transfers we use endpoint 0x00 by convention (like EP0 OUT).
  // Data layout matches common (req, value, index). Adjust if PandaSpiHandle packs differently.
  std::vector<uint8_t> ctrl;
  ctrl.reserve(1 + 2 + 2);
  ctrl.push_back(request);
  ctrl.push_back(uint8_t(param1 & 0xFF)); ctrl.push_back(uint8_t((param1 >> 8) & 0xFF));
  ctrl.push_back(uint8_t(param2 & 0xFF)); ctrl.push_back(uint8_t((param2 >> 8) & 0xFF));

  dlog("control_write(req=0x%02X, p1=0x%04X, p2=0x%04X, timeout=%u) tx=%zu [%s]",
         request, param1, param2, timeout, ctrl.size(), hex_preview(ctrl.data(), ctrl.size()).c_str());

  std::vector<uint8_t> ack, resp;
  if (!transfer_locked(/*endpoint=*/0x00, ctrl.data(), ctrl.size(), /*max_rx_len=*/0, ack, resp, timeout)) {
    return -1;
  }
  // Expect ack length == ctrl.size(), resp empty
  return 0;
}

int PandaSocketHandle::control_read(uint8_t request, uint16_t param1, uint16_t param2,
                   unsigned char *data, uint16_t length, unsigned int timeout) {
  std::lock_guard<std::recursive_mutex> lk(hw_lock);

  std::vector<uint8_t> ctrl;
  ctrl.reserve(1 + 2 + 2);
  ctrl.push_back(request);
  ctrl.push_back(uint8_t(param1 & 0xFF)); ctrl.push_back(uint8_t((param1 >> 8) & 0xFF));
  ctrl.push_back(uint8_t(param2 & 0xFF)); ctrl.push_back(uint8_t((param2 >> 8) & 0xFF));

  dlog("control_read(req=0x%02X, p1=0x%04X, p2=0x%04X, len=%u, timeout=%u) tx=%zu [%s]",
       request, param1, param2, length, timeout, ctrl.size(), hex_preview(ctrl.data(), ctrl.size()).c_str());

  std::vector<uint8_t> ack, resp;
  if (!transfer_locked(/*endpoint=*/0x00, ctrl.data(), ctrl.size(), /*max_rx_len=*/length, ack, resp, timeout)) {
    return -1;
  }
  // Copy response bytes out
  const int n = std::min<int>(int(resp.size()), int(length));
  if (n > 0) ::memcpy(data, resp.data(), size_t(n));
  return n;
}

int PandaSocketHandle::bulk_write(unsigned char endpoint, unsigned char* data, int length, unsigned int timeout) {
  std::lock_guard<std::recursive_mutex> lk(hw_lock);

  size_t len = size_t(std::max(0, length));
  dlog("bulk_write(ep=0x%02X, len=%zu, timeout=%u) [%s]",
       endpoint, len, timeout, hex_preview(reinterpret_cast<uint8_t*>(data), len).c_str());

  std::vector<uint8_t> ack, resp;
  if (!transfer_locked(endpoint, data, size_t(std::max(0, length)), /*max_rx_len=*/0, ack, resp, timeout)) {
    return -1;
  }
  // Expect ack length == length, no resp
  return length;
}

int PandaSocketHandle::bulk_read(unsigned char endpoint, unsigned char* data, int length, unsigned int timeout) {
  std::lock_guard<std::recursive_mutex> lk(hw_lock);
  int want = std::max(0, length);
  dlog("bulk_read(ep=0x%02X, len=%d, timeout=%u)", endpoint, want, timeout);

  std::vector<uint8_t> ack, resp;
  if (!transfer_locked(endpoint, /*tx=*/nullptr, /*tx_len=*/0, /*rx_len=*/uint16_t(std::max(0, length)), ack, resp, timeout)) {
    return -1;
  }
  const int n = std::min<int>(int(resp.size()), std::max(0, length));
  if (n > 0) ::memcpy(data, resp.data(), size_t(n));
  return n;
}

void PandaSocketHandle::cleanup() {
  std::lock_guard<std::recursive_mutex> lk(hw_lock);
  if (fd >= 0) { ::close(fd); fd = -1; }
}

bool PandaSocketHandle::open() {
  if (fd >= 0) return true;

  addrinfo hints{}; hints.ai_socktype = SOCK_STREAM; hints.ai_family = AF_UNSPEC;
  addrinfo *res = nullptr;
  int rc = ::getaddrinfo(host_.c_str(), port_.c_str(), &hints, &res);
  if (rc != 0) { dlog("open: getaddrinfo(%s:%s): %s", host_.c_str(), port_.c_str(), gai_strerror(rc)); return false; }

  int s = -1;
  for (addrinfo *ai = res; ai; ai = ai->ai_next) {
    s = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (s < 0) continue;

    // optional timeouts
    if (const char *to = ::getenv("PANDA_SPI_SOCKET_TIMEOUT_MS")) {
      int ms = std::max(0, atoi(to));
      timeval tv{ ms/1000, (ms%1000)*1000 };
      ::setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
      ::setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    }
    int one = 1;
    ::setsockopt(s, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    ::setsockopt(s, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));

    if (::connect(s, ai->ai_addr, ai->ai_addrlen) == 0) {
      fd = s; break;
    }
    ::close(s); s = -1;
  }
  ::freeaddrinfo(res);

  if (fd < 0) { dlog("open: connect(%s:%s) failed", host_.c_str(), port_.c_str()); return false; }

  dlog("open: connected to %s:%s", host_.c_str(), port_.c_str());
  return true;
}

#if 0
bool PandaSocketHandle::open() {
  if (fd >= 0) return true;
  int s = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (s < 0) return false;

  // Optional per-socket timeout (both send/recv) based on env PANDA_SPI_SOCKET_TIMEOUT (ms)
  if (const char *to = ::getenv("PANDA_SPI_SOCKET_TIMEOUT_MS")) {
    int ms = std::max(0, atoi(to));
    timeval tv{ ms / 1000, (ms % 1000) * 1000 };
    ::setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
  }

  sockaddr_un un{};
  un.sun_family = AF_UNIX;

  size_t n = std::min<size_t>(sizeof(un.sun_path)-1, sock_path.size());
  ::memcpy(un.sun_path, sock_path.data(), n); un.sun_path[n] = '\0';
  int e = ::connect(s, reinterpret_cast<sockaddr*>(&un), sizeof(un));

  if (e < 0) {
    LOGE("Unable to connect to socket %s, err %d", sock_path.c_str(), e);
    ::close(s); return false;
  }
  fd = s;
  return true;
}
#endif

std::vector<std::string> PandaSocketHandle::list() {
#ifdef ADCU_USE_UDS
  // UDS transport isn't enumerated like USB; return a single logical entry.
  const char *p = default_sock_path();
  return { p };
#endif
  return { std::string("tcp:") + default_host() + ":" + default_port() };
}

// Builds the SPI header exactly like PandaSpiHandle (LE <BBHH> + 1B checksum)
std::vector<uint8_t> PandaSocketHandle::make_spi_header(uint8_t endpoint, uint16_t tx_len, uint16_t rx_len) {
  std::vector<uint8_t> h; h.reserve(1+1+2+2+1);
  h.push_back(SYNC);
  h.push_back(endpoint);
  put_le16(h, tx_len);
  put_le16(h, rx_len);
  h.push_back(panda_spi_header_checksum(h.data(), h.size()));
  return h;
}
#endif  /* __ADCU__ */
