#!/usr/bin/env python3
# tools/spi_socketd.py
#
# UDS daemon for Panda socket transport:
#   - UDS REQ/RESP framing (no endpoint in UDS header)
#   - Parses SPI header (<BBHH + checksum) to extract endpoint/lengths
#   - RX FIFO per endpoint so bulk_read() drains it (CAN simulate)
#   - control_read:
#       0xD2 -> health_t (exact packed struct)
#       0xC2 -> can_health_t (bus from param1)
#   - No SPI hardware I/O; logs + fabricated responses + CAN inject support

import os
import socket
import struct
import threading
import zlib
import logging
import time
from collections import deque

# ---------------- Config (env) ----------------
SOCK_PATH = os.getenv("PANDA_SPI_SOCKET", "/tmp/panda_spi.sock")
BIND_HOST = os.getenv("PANDA_SPI_BIND", "0.0.0.0")
PORT = int(os.getenv("PANDA_SPI_PORT", "13337"))

INJECT_PATH = os.getenv("PANDA_SPI_INJECT", "/tmp/panda_spi_inject.sock")  # AF_UNIX/DGRAM injector

LOG_LEVEL = os.getenv("PANDA_SPI_LOGLEVEL", "INFO").upper()

# SPI header expectations
SYNC = int(os.getenv("PANDA_SPI_SYNC", "170"))  # 0xAA default; must match client
CHECKSUM_MODE = os.getenv("PANDA_SPI_HDR_CHECKSUM", "xor")  # 'xor' placeholder; set 'none' to skip

# CAN simulation endpoints
CAN_TX_EP = int(os.getenv("PANDA_SIM_CAN_TX_EP", "1"), 0)    # e.g. 0x01
CAN_RX_EP = int(os.getenv("PANDA_SIM_CAN_RX_EP", "129"), 0)  # e.g. 0x81

# Behavior toggles
LOOPBACK = os.getenv("PANDA_SIM_CAN_LOOPBACK", "1") != "0"
FAKE_CAN = os.getenv("PANDA_SIM_CAN_FAKE", "0") != "0"
FAKE_HZ = float(os.getenv("PANDA_SIM_CAN_FAKE_HZ", "10"))
READ_BLOCK_MS = int(os.getenv("PANDA_SIM_READ_BLOCK_MS", "50"))

# ---------------- UDS framing ----------------
UDS_MAGIC = b"PSCK"
UDS_VER = 1
REQ_HDR = struct.Struct("!4sB H I I")  # magic, ver, hlen, dlen, rlen
RSP_HDR = struct.Struct("!4sB I I")    # magic, ver, alen, rlen

# ---------------- Logging ----------------
logging.basicConfig(
  level=getattr(logging, LOG_LEVEL, logging.INFO),
  format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("spi_socketd")

def _hex_preview(b: bytes, max_len: int = 32) -> str:
  if not b:
    return "<empty>"
  shown = b[:max_len].hex(" ")
  return shown + ("" if len(b) <= max_len else f" ... (+{len(b)-max_len} bytes)")

def _recvn(sock: socket.socket, n: int) -> bytes:
  buf = bytearray()
  while len(buf) < n:
    chunk = sock.recv(n - len(buf))
    if not chunk:
      raise ConnectionError("peer closed")
    buf.extend(chunk)
  return bytes(buf)

def _send_response(conn: socket.socket, ack: bytes, resp: bytes) -> None:
  payload = ack + resp
  hdr = RSP_HDR.pack(UDS_MAGIC, UDS_VER, len(ack), len(resp))
  crc = struct.pack("!I", zlib.crc32(payload) & 0xFFFFFFFF)
  conn.sendall(hdr + payload + crc)

def _hdr_checksum(b: bytes) -> int:
  if CHECKSUM_MODE == "none":
    return 0
  # XOR placeholder; swap if your SPI header checksum differs
  s = 0
  for x in b:
    s ^= x
  return s & 0xFF

# ---------------- RX FIFOs per endpoint ----------------
class RXQueues:
  def __init__(self):
    self.lock = threading.Lock()
    self.not_empty = threading.Condition(self.lock)
    self.queues: dict[int, deque[bytes]] = {}

  def push(self, ep: int, data: bytes):
    with self.lock:
      q = self.queues.setdefault(ep & 0xFF, deque())
      q.append(bytes(data))
      self.not_empty.notify_all()

  def pop_up_to(self, ep: int, nbytes: int, block_ms: int) -> bytes:
    ep &= 0xFF
    deadline = time.monotonic() + (block_ms / 1000.0)
    with self.lock:
      q = self.queues.setdefault(ep, deque())
      while not q and block_ms > 0 and time.monotonic() < deadline:
        self.not_empty.wait(timeout=max(0.0, deadline - time.monotonic()))
      if not q:
        return b""
      out = bytearray()
      while q and len(out) < nbytes:
        chunk = q[0]
        if len(out) + len(chunk) <= nbytes:
          out += chunk
          q.popleft()
        else:
          need = nbytes - len(out)
          out += chunk[:need]
          q[0] = chunk[need:]
      return bytes(out)

rxq = RXQueues()

# ---------------- Optional fake CAN producer ----------------
def _make_demo_can_frame(seq: int) -> bytes:
  # Demo 16B record (not panda-official):
  # <I uptime_ms, I arb_id, B bus, B dlc, 8s data>
  ts = int(time.time() * 1000) & 0xFFFFFFFF
  arb_id = 0x123 + (seq & 0x7)
  bus = 0
  dlc = 8
  data = bytes((seq + i) & 0xFF for i in range(8))
  return struct.pack("<IIBB8s", ts, arb_id, bus, dlc, data)

def fake_can_thread():
  log.info("FAKE CAN producer started at %.1f Hz -> ep=0x%02X", FAKE_HZ, CAN_RX_EP & 0xFF)
  period = 1.0 / max(1e-3, FAKE_HZ)
  seq = 0
  while True:
    rxq.push(CAN_RX_EP, _make_demo_can_frame(seq))
    seq += 1
    time.sleep(period)

# ---------------- Injector socket (AF_UNIX/DGRAM) ----------------
def injector_thread():
  # Packet: ep(1) | len(le16) | data
  if os.path.exists(INJECT_PATH):
    os.unlink(INJECT_PATH)
  s = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
  s.bind(INJECT_PATH)
  os.chmod(INJECT_PATH, 0o660)
  log.info("Injector @ %s (pkt: ep(1) | len(le16) | data)", INJECT_PATH)
  try:
    while True:
      pkt, _ = s.recvfrom(65535)
      if len(pkt) < 3:
        continue
      ep = pkt[0]
      ln = int.from_bytes(pkt[1:3], "little")
      data = pkt[3:3+ln]
      rxq.push(ep, data)
      log.debug("Injected %d bytes to ep=0x%02X [%s]", len(data), ep, _hex_preview(data))
  finally:
    try: s.close()
    except: pass
    try: os.unlink(INJECT_PATH)
    except: pass

# ---------------- control_read packers (EXACT structs) ----------------
# health_t (packed), little-endian, exact order from your definition
def pack_health_t(target_len: int) -> bytes:
  # Tunables (env), with plausible defaults
  volts_mv  = int(float(os.getenv("PANDA_SIM_HEALTH_VOLTS", "12.1")) * 1000)   # 12100 mV
  curr_ma   = int(float(os.getenv("PANDA_SIM_HEALTH_CURR",  "0.10")) * 1000)   # 100 mA
  ign_line  = 1 if os.getenv("PANDA_SIM_IGN_LINE", "1") != "0" else 0
  ign_can   = 1 if os.getenv("PANDA_SIM_IGN_CAN", "1") != "0" else 0
  controls  = 1 if os.getenv("PANDA_SIM_CTRL_ALLOWED", "1") != "0" else 0
  car_harn  = int(os.getenv("PANDA_SIM_CAR_HARNESS", "0")) & 0xFF
  safety_md = int(os.getenv("PANDA_SIM_SAFETY_MODE", "0")) & 0xFF
  safety_pa = int(os.getenv("PANDA_SIM_SAFETY_PARAM", "0")) & 0xFFFF
  fault_st  = int(os.getenv("PANDA_SIM_FAULT_STATUS", "0")) & 0xFF
  pwr_save  = 0
  hb_lost   = 0
  alt_exp   = 0
  intr_load = float(os.getenv("PANDA_SIM_INTERRUPT_LOAD", "0.01"))
  fan_power = int(os.getenv("PANDA_SIM_FAN_POWER", "0")) & 0xFF
  rx_chk_inv= int(os.getenv("PANDA_SIM_SAFETY_RX_CHECKS_INVALID", "0")) & 0xFF
  spi_chk_err = int(os.getenv("PANDA_SIM_SPI_CHKSUM_ERR_CNT", "0")) & 0xFFFF
  fan_stall = int(os.getenv("PANDA_SIM_FAN_STALL_CNT", "0")) & 0xFF
  sbu1_mv   = int(os.getenv("PANDA_SIM_SBU1_MV", "0")) & 0xFFFF
  sbu2_mv   = int(os.getenv("PANDA_SIM_SBU2_MV", "0")) & 0xFFFF
  som_rst   = int(os.getenv("PANDA_SIM_SOM_RESET", "0")) & 0xFF

  uptime_ms = int(time.time() * 1000) & 0xFFFFFFFF

  # 8x uint32, then fields as declared
  blob = struct.pack(
    "<" + "I"*8 + "5B" + "H" + "B" + "B" + "B" + "H" + "f" + "B" + "B" + "H" + "B" + "H" + "H" + "B",
    uptime_ms,            # uptime_pkt
    volts_mv,             # voltage_pkt
    curr_ma,              # current_pkt
    0,                    # safety_tx_blocked_pkt
    0,                    # safety_rx_invalid_pkt
    0,                    # tx_buffer_overflow_pkt
    0,                    # rx_buffer_overflow_pkt
    0,                    # faults_pkt
    ign_line,             # ignition_line_pkt
    ign_can,              # ignition_can_pkt
    controls,             # controls_allowed_pkt
    car_harn,             # car_harness_status_pkt
    safety_md,            # safety_mode_pkt
    safety_pa,            # safety_param_pkt
    fault_st,             # fault_status_pkt
    pwr_save,             # power_save_enabled_pkt
    hb_lost,              # heartbeat_lost_pkt
    alt_exp,              # alternative_experience_pkt
    intr_load,            # interrupt_load_pkt (float)
    fan_power,            # fan_power
    rx_chk_inv,           # safety_rx_checks_invalid_pkt
    spi_chk_err,          # spi_checksum_error_count_pkt
    fan_stall,            # fan_stall_count
    sbu1_mv,              # sbu1_voltage_mV
    sbu2_mv,              # sbu2_voltage_mV
    som_rst               # som_reset_triggered
  )
  # Truncate/pad to exactly the requested length (control_read length)
  return (blob[:target_len]) if len(blob) >= target_len else (blob + bytes(target_len - len(blob)))

# can_health_t (packed), little-endian, exact order
def pack_can_health_t(bus: int, target_len: int) -> bytes:
  # Tunables / demo counters
  can_speed      = int(os.getenv(f"PANDA_SIM_CAN{bus}_SPEED", "500000")) & 0xFFFF
  can_data_speed = int(os.getenv(f"PANDA_SIM_CAN{bus}_DATA_SPEED", "2000000")) & 0xFFFF
  canfd_enabled  = 1 if os.getenv(f"PANDA_SIM_CAN{bus}_FD", "1") != "0" else 0
  brs_enabled    = 1 if os.getenv(f"PANDA_SIM_CAN{bus}_BRS", "1") != "0" else 0
  canfd_non_iso  = 0

  now = int(time.time() * 1000)
  # Simple changing counters for demo
  total_rx = (now // 10) & 0xFFFFFFFF
  total_tx = (now // 12) & 0xFFFFFFFF
  total_err= (now // 1000) & 0xFFFFFFFF

  blob = struct.pack(
    "<" + "B" + "I" + "B"*8 + "I"*7 + "H" + "H" + "B"*3 + "I"*4,
    0,                 # bus_off
    0,                 # bus_off_cnt
    0, 0,              # error_warning, error_passive
    0, 0,              # last_error, last_stored_error
    0, 0,              # last_data_error, last_data_stored_error
    0, 0,              # receive_error_cnt, transmit_error_cnt
    total_err,         # total_error_cnt
    0,                 # total_tx_lost_cnt
    0,                 # total_rx_lost_cnt
    total_tx,          # total_tx_cnt
    total_rx,          # total_rx_cnt
    0,                 # total_fwd_cnt
    0,                 # total_tx_checksum_error_cnt
    can_speed,         # can_speed
    can_data_speed,    # can_data_speed
    canfd_enabled,     # canfd_enabled
    brs_enabled,       # brs_enabled
    canfd_non_iso,     # canfd_non_iso
    0,                 # irq0_call_rate
    0,                 # irq1_call_rate
    0,                 # irq2_call_rate
    0                  # can_core_reset_cnt
  )
  return (blob[:target_len]) if len(blob) >= target_len else (blob + bytes(target_len - len(blob)))

def pack_hw_version_str() -> bytes:
  return bytes([11])

# ---------------- Main request handler ----------------
def handle_client(conn: socket.socket, addr, *, preview_bytes: int = 32) -> None:
  try:
    while True:
      # Read UDS request header
      hdr = _recvn(conn, REQ_HDR.size)
      magic, ver, hlen, dlen, rlen = REQ_HDR.unpack(hdr)
      if magic != UDS_MAGIC or ver != UDS_VER:
        log.error("Bad UDS header: magic=%r ver=%r", magic, ver)
        break

      body_crc = _recvn(conn, hlen + dlen + 4)
      body, crc_bytes = body_crc[:-4], body_crc[-4:]
      crc_expect = struct.unpack("!I", crc_bytes)[0]
      crc_calc = zlib.crc32(body) & 0xFFFFFFFF
      if crc_calc != crc_expect:
        log.error("CRC mismatch: calc=0x%08X expect=0x%08X", crc_calc, crc_expect)
        break

      header = body[:hlen]
      data = body[hlen:]

      # Parse SPI header: <BBHH> + 1B checksum
      if hlen < 1+1+2+2+1:
        log.error("SPI header too short: %d", hlen); break
      sync, endpoint = header[0], header[1]
      tx_len, rx_len_hdr = struct.unpack_from("<HH", header, 2)
      chk = header[1+1+2+2]
      if sync != (SYNC & 0xFF):
        log.warning("Unexpected SYNC: 0x%02X (wanted 0x%02X)", sync, SYNC & 0xFF)
      if CHECKSUM_MODE != "none":
        calc = _hdr_checksum(header[:-1])
        if chk != calc:
          log.warning("SPI hdr checksum mismatch: got=0x%02X calc=0x%02X", chk, calc)

      log.info("REQ: ep=0x%02X tx_len=%d rx_len=%d (dlen=%d) UDS_rlen=%d",
               endpoint, tx_len, rx_len_hdr, dlen, rlen)
      log.debug("  header: %s", _hex_preview(header, preview_bytes))
      log.debug("  data  : %s", _hex_preview(data, preview_bytes))

      # Defaults
      ack = b""
      resp = b""

      # Identify control vs bulk by header/data sizes
      is_ctrl = (dlen == 5) and (tx_len == 5) and (endpoint in (0x00, 0x80))
      if is_ctrl:
        # data = [request(1), param1(le16), param2(le16)]
        req = data[0]
        p1 = int.from_bytes(data[1:3], "little")
        p2 = int.from_bytes(data[3:5], "little")
        want = int(rlen)

        log.info("CTRL: ep=0x%02X req=0x%02X p1=0x%04X p2=0x%04X want=%d",
                 endpoint, req, p1, p2, want)

        if endpoint == 0x00 and want > 0:
          # control_read
          if req == 0xD2:
            # health_t
            resp = pack_health_t(want)
            ack = b"\x00" * dlen
            log.debug("CTRL 0xD2 (health_t): %d bytes [%s]", len(resp), _hex_preview(resp))
          elif req == 0xC2:
            # can_health_t (bus from param1)
            bus = p1 & 0xFF
            resp = pack_can_health_t(bus, want)
            ack = b"\x00" * dlen
            log.debug("CTRL 0xC2 (can_health_t, bus=%d): %d bytes [%s]", bus, len(resp), _hex_preview(resp))
          elif req == 0xC1:
            resp = pack_hw_version_str(); ack = b"\x00" * dlen
            log.debug("CTRL 0xC1 (version): %d bytes [%s]", len(resp), _hex_preview(resp))
          else:
            # unknown control_read -> zeros
            resp = b"\x00" * want
            ack = b"\x00" * dlen
            log.debug("CTRL 0x%02X (unknown): %d zero bytes", req, len(resp))
        else:
          # control_write (or read with want==0): ack only
          ack = b"\x00" * dlen
          resp = b""

      elif tx_len == dlen and rx_len_hdr == 0:
        # bulk_write
        ack = b"\x00" * dlen
        if LOOPBACK and endpoint == (CAN_TX_EP & 0xFF) and dlen:
          rxq.push(CAN_RX_EP, data)
          log.debug("Loopback: queued %d bytes to CAN RX ep=0x%02X", len(data), CAN_RX_EP & 0xFF)

      elif tx_len == 0 and dlen == 0:
        # bulk_read: serve from RX FIFO
        want = int(rlen)
        resp = rxq.pop_up_to(endpoint, want, READ_BLOCK_MS)
        ack = b""

      else:
        # mixed/unhandled: echo ack + zero resp
        ack = b"\x00" * dlen
        resp = b"\x00" * int(rlen)

      _send_response(conn, ack, resp)
      log.debug("RESP: ep=0x%02X ack=%d resp=%d [%s]",
                endpoint, len(ack), len(resp), _hex_preview(resp))

  except Exception as e:
    log.error("Client handler error: %s", e)
  finally:
    try: conn.close()
    except Exception: pass
    log.debug("Client connection closed")

# ---------------- Server ----------------
def serve(sock_path: str) -> None:
  # Unix domain socket connection
  # if os.path.exists(sock_path):
  #   os.unlink(sock_path)
  # srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
  # srv.bind(sock_path)
  # os.chmod(sock_path, 0o660)
  # srv.listen(8)
  # log.info("Listening on %s", sock_path)

  # IP connection
  srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
  srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
  srv.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
  srv.bind((BIND_HOST, PORT))
  srv.listen(16)
  log.info("Listening on %s:%d", BIND_HOST, PORT)

  threading.Thread(target=injector_thread, daemon=True).start()
  if FAKE_CAN:
    threading.Thread(target=fake_can_thread, daemon=True).start()

  try:
    while True:
      conn, addr = srv.accept()
      threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()
  finally:
    try: srv.close()
    except: pass
    try: os.unlink(sock_path)
    except: pass
    log.info("Server stopped")

if __name__ == "__main__":
  serve(SOCK_PATH)
