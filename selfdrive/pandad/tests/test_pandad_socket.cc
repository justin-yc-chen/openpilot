// TCP daemon with 4 threads + SocketCAN backend.
// CAN on-wire: can_header(6B) + data (DLC bytes)
//   Byte0: reserved:1 | bus:3 | dlc:4
//   Bytes1..4 (LE u32): rejected:1 | returned:1 | extended:1 | addr:29
//   Byte5: checksum = XOR(bytes[0..4])
//
// Transport: PSCK/VER=1 big-endian headers + CRC32(payload)
// Embedded subheader: SPI <BBHH(LE)> + 1B checksum (XOR) as before.
//
// Build: gcc -O2 -pthread -o test_pandad_socket test_pandad_socket.cc

#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <linux/can.h>
#include <linux/can/raw.h>
#include <net/if.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdarg.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>
#include <poll.h>

// ================= Config (env) =================
static const char *ENV_BIND   = "PANDA_SPI_BIND";
static const char *ENV_PORT   = "PANDA_SPI_PORT";
static const char *ENV_SYNC   = "PANDA_SPI_SYNC";
static const char *ENV_HDRCK  = "PANDA_SPI_HDR_CHECKSUM"; // "xor" or "none"
static const char *ENV_RXEP   = "PANDA_SIM_CAN_RX_EP";
static const char *ENV_TXEP   = "PANDA_SIM_CAN_TX_EP";
static const char *ENV_IFACES = "PANDA_SIM_CAN_IFACES";   // "vcan1"
static const char *ENV_RBLKMS = "PANDA_SIM_READ_BLOCK_MS";// "50"

// ================= Logging =================
static void dlog(const char *fmt, ...) {
  va_list ap; va_start(ap, fmt);
  struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
  fprintf(stdout, "[%ld.%03ld] ", ts.tv_sec, ts.tv_nsec/1000000);
  vfprintf(stdout, fmt, ap);
  fputc('\n', stdout);
  va_end(ap);
}

// ================= Endian helpers =================
static inline uint16_t be16(const uint8_t *p){ return (uint16_t)p[0]<<8 | p[1]; }
static inline uint32_t be32(const uint8_t *p){ return ((uint32_t)p[0]<<24)|((uint32_t)p[1]<<16)|((uint32_t)p[2]<<8)|p[3]; }
static inline void put_be16(uint8_t *p, uint16_t v){ p[0]=(uint8_t)(v>>8); p[1]=(uint8_t)v; }
static inline void put_be32(uint8_t *p, uint32_t v){ p[0]=(uint8_t)(v>>24); p[1]=(uint8_t)(v>>16); p[2]=(uint8_t)(v>>8); p[3]=(uint8_t)v; }

// ================= CRC32 (IEEE) =================
static uint32_t crc32_tab[256];
static void crc32_init(void){
  for (uint32_t i=0;i<256;i++){
    uint32_t c=i;
    for (int j=0;j<8;j++) c = (c&1)?(0xEDB88320U ^ (c>>1)):(c>>1);
    crc32_tab[i]=c;
  }
}
static inline uint32_t crc32_ieee(const void *data, size_t len){
  const uint8_t *p=(const uint8_t*)data; uint32_t c=0xFFFFFFFFU;
  for (size_t i=0;i<len;i++) c = crc32_tab[(c ^ p[i]) & 0xFF] ^ (c >> 8);
  return c ^ 0xFFFFFFFFU;
}

// ================= Byte FIFO (CAN_RX_QUEUE) =================
typedef struct {
  uint8_t *buf; size_t len, cap;
  pthread_mutex_t mu; pthread_cond_t cv;
} fifo_t;

static void fifo_init(fifo_t *f){ memset(f,0,sizeof(*f)); pthread_mutex_init(&f->mu,NULL); pthread_cond_init(&f->cv,NULL); }
static void fifo_free(fifo_t *f){ free(f->buf); f->buf=NULL; f->len=f->cap=0; pthread_mutex_destroy(&f->mu); pthread_cond_destroy(&f->cv); }
static void fifo_push(fifo_t *f, const uint8_t *data, size_t n){
  pthread_mutex_lock(&f->mu);
  if (f->len + n > f->cap){
    size_t ncap = f->cap ? f->cap*2 : 4096;
    while (ncap < f->len+n) ncap*=2;
    f->buf = (uint8_t*)realloc(f->buf, ncap);
    f->cap = ncap;
  }
  memcpy(f->buf + f->len, data, n);
  f->len += n;
  pthread_cond_broadcast(&f->cv);
  pthread_mutex_unlock(&f->mu);
}
static size_t fifo_pop_up_to(fifo_t *f, uint8_t *out, size_t want, int block_ms){
  size_t got = 0; struct timespec ts;
  pthread_mutex_lock(&f->mu);
  if (f->len==0 && block_ms>0){
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_nsec += (block_ms%1000)*1000000L;
    ts.tv_sec  += block_ms/1000 + ts.tv_nsec/1000000000L;
    ts.tv_nsec %= 1000000000L;
    pthread_cond_timedwait(&f->cv, &f->mu, &ts);
  }
  if (f->len){
    got = (want < f->len) ? want : f->len;
    memcpy(out, f->buf, got);
    memmove(f->buf, f->buf + got, f->len - got);
    f->len -= got;
  }
  pthread_mutex_unlock(&f->mu);
  return got;
}

// ================= CAN TX queue (typed) =================
typedef struct {
  int bus;              // 0..N-1 -> interface index
  bool is_fd;           // false: classic CAN; true: CAN FD
  union {
    struct can_frame     cf;   // classic
    struct canfd_frame   cfd;  // FD
  } u;
} tx_item_t;

typedef struct tx_node {
  tx_item_t item;
  struct tx_node *next;
} tx_node_t;

typedef struct {
  tx_node_t *head, *tail;
  pthread_mutex_t mu; pthread_cond_t cv;
} tx_queue_t;

static void txq_init(tx_queue_t *q){ memset(q,0,sizeof(*q)); pthread_mutex_init(&q->mu,NULL); pthread_cond_init(&q->cv,NULL); }
static void txq_free(tx_queue_t *q){ pthread_mutex_destroy(&q->mu); pthread_cond_destroy(&q->cv); }
static void txq_push(tx_queue_t *q, const tx_item_t *it){
  tx_node_t *n=(tx_node_t*)malloc(sizeof(*n)); if (!n) return; n->item=*it; n->next=NULL;
  pthread_mutex_lock(&q->mu);
  if (q->tail) q->tail->next=n; else q->head=n;
  q->tail=n; pthread_cond_signal(&q->cv); pthread_mutex_unlock(&q->mu);
}
static bool txq_pop(tx_queue_t *q, tx_item_t *out){
  pthread_mutex_lock(&q->mu);
  while (!q->head) pthread_cond_wait(&q->cv, &q->mu);
  tx_node_t *n=q->head; q->head=n->next; if (!q->head) q->tail=NULL;
  pthread_mutex_unlock(&q->mu);
  *out = n->item; free(n); return true;
}

// ================= Globals & env =================
static volatile bool g_running = true;

static uint8_t  SYNC_BYTE  = 0xAA;
static int      HDR_XOR    = 1;       // 1=xor checksum on SPI header, 0=none
static uint8_t  CAN_RX_EP  = 0x81;
static uint8_t  CAN_TX_EP  = 0x03;
static int      READ_BLOCK_MS = 50;

static int g_listen_fd = -1;

// single client slot (accept -> socket_client)
static int g_client_fd = -1;
static pthread_mutex_t g_client_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_client_cv = PTHREAD_COND_INITIALIZER;

// SocketCAN ifaces
typedef struct {
  int fd;
  char ifname[IFNAMSIZ];
  int bus_index;
} can_iface_t;

static can_iface_t *g_ifaces = NULL;
static int g_num_ifaces = 0;

// queues
static fifo_t   g_can_rx_fifo;  // CAN_RX_QUEUE: bytes of [can_header+data] records
static tx_queue_t g_can_tx_queue;

// --- CAN RX logging knobs ---
static int LOG_CAN_RX_ENQ = 1;              // enable/disable RX enqueue logs
static size_t LOG_CAN_RX_BYTES = 32;        // max data bytes to show

static void hex_preview(char *dst, size_t dstsz, const uint8_t *p, size_t n, size_t max_bytes) {
  size_t pos = 0, lim = (n < max_bytes) ? n : max_bytes;
  for (size_t i = 0; i < lim && pos + 3 < dstsz; i++) {
    pos += (size_t)snprintf(dst + pos, dstsz - pos, "%02X ", p[i]);
  }
  if (n > lim && pos + 20 < dstsz) pos += (size_t)snprintf(dst + pos, dstsz - pos, "... (+%zu)", n - lim);
  if (pos == 0 && dstsz) dst[0] = '\0';
}

// ================= Socket helpers =================
static ssize_t read_n(int fd, void *buf, size_t n){
  size_t got=0; while (got<n){
    ssize_t r = recv(fd, (uint8_t*)buf+got, n-got, 0);
    if (r==0) return 0;
    if (r<0){ if (errno==EINTR) continue; return -1; }
    got += (size_t)r;
  } return (ssize_t)got;
}
static ssize_t write_all(int fd, const void *buf, size_t n){
  size_t off=0; while (off<n){
    ssize_t w = send(fd, (const uint8_t*)buf+off, n-off, 0);
    if (w<=0){ if (w<0 && errno==EINTR) continue; return -1; }
    off += (size_t)w;
  } return (ssize_t)off;
}

// ================= Transport constants =================
static const uint8_t PSCK_MAGIC[4] = {'P','S','C','K'};
static const uint8_t PSCK_VER = 1;

// ================= Control structs (packed) =================
#pragma pack(push,1)
typedef struct {
  uint32_t uptime_pkt;
  uint32_t voltage_pkt;
  uint32_t current_pkt;
  uint32_t safety_tx_blocked_pkt;
  uint32_t safety_rx_invalid_pkt;
  uint32_t tx_buffer_overflow_pkt;
  uint32_t rx_buffer_overflow_pkt;
  uint32_t faults_pkt;
  uint8_t  ignition_line_pkt;
  uint8_t  ignition_can_pkt;
  uint8_t  controls_allowed_pkt;
  uint8_t  car_harness_status_pkt;
  uint8_t  safety_mode_pkt;
  uint16_t safety_param_pkt;
  uint8_t  fault_status_pkt;
  uint8_t  power_save_enabled_pkt;
  uint8_t  heartbeat_lost_pkt;
  uint16_t alternative_experience_pkt;
  float    interrupt_load_pkt;
  uint8_t  fan_power;
  uint8_t  safety_rx_checks_invalid_pkt;
  uint16_t spi_checksum_error_count_pkt;
  uint8_t  fan_stall_count;
  uint16_t sbu1_voltage_mV;
  uint16_t sbu2_voltage_mV;
  uint8_t  som_reset_triggered;
} health_t;

typedef struct {
  uint8_t  bus_off;
  uint32_t bus_off_cnt;
  uint8_t  error_warning;
  uint8_t  error_passive;
  uint8_t  last_error;
  uint8_t  last_stored_error;
  uint8_t  last_data_error;
  uint8_t  last_data_stored_error;
  uint8_t  receive_error_cnt;
  uint8_t  transmit_error_cnt;
  uint32_t total_error_cnt;
  uint32_t total_tx_lost_cnt;
  uint32_t total_rx_lost_cnt;
  uint32_t total_tx_cnt;
  uint32_t total_rx_cnt;
  uint32_t total_fwd_cnt;
  uint32_t total_tx_checksum_error_cnt;
  uint16_t can_speed;
  uint16_t can_data_speed;
  uint8_t  canfd_enabled;
  uint8_t  brs_enabled;
  uint8_t  canfd_non_iso;
  uint32_t irq0_call_rate;
  uint32_t irq1_call_rate;
  uint32_t irq2_call_rate;
  uint32_t can_core_reset_cnt;
} can_health_t;

typedef struct {
  uint8_t reserved : 1;
  uint8_t bus : 3;
  uint8_t data_len_code : 4;
  uint8_t rejected : 1;
  uint8_t returned : 1;
  uint8_t extended : 1;
  uint32_t addr : 29;
  uint8_t checksum : 8;
} can_header_t;
#pragma pack(pop)


// ================= Helpers =================
static uint8_t spi_hdr_chk(const uint8_t *b, size_t n){ if (!HDR_XOR) return 0; uint8_t s=0; for(size_t i=0;i<n;i++) s^=b[i]; return s; }

static void fill_health(health_t *h){
  memset(h,0,sizeof(*h));
  struct timespec ts; clock_gettime(CLOCK_MONOTONIC,&ts);
  h->uptime_pkt = (uint32_t)((ts.tv_sec*1000ULL) + ts.tv_nsec/1000000ULL);
  const char *e;
  double volts = (e=getenv("PANDA_SIM_HEALTH_VOLTS")) ? atof(e) : 12.1;
  double amps  = (e=getenv("PANDA_SIM_HEALTH_CURR"))  ? atof(e) : 0.10;
  h->voltage_pkt = (uint32_t)(volts*1000.0);
  h->current_pkt = (uint32_t)(amps*1000.0);
  h->ignition_line_pkt = 1; h->ignition_can_pkt = 1; h->controls_allowed_pkt = 1;
  h->interrupt_load_pkt = 0.01f;
}
static void fill_can_health(int bus, can_health_t *c){
  memset(c,0,sizeof(*c));
  const char *e; char key[64];
  int sp  = 500000, dsp = 2000000, fd=1, brs=1;
  snprintf(key,sizeof(key),"PANDA_SIM_CAN%d_SPEED", bus);     if ((e=getenv(key))) sp  = atoi(e);
  snprintf(key,sizeof(key),"PANDA_SIM_CAN%d_DATA_SPEED", bus); if ((e=getenv(key))) dsp = atoi(e);
  snprintf(key,sizeof(key),"PANDA_SIM_CAN%d_FD", bus);         if ((e=getenv(key))) fd  = atoi(e)!=0;
  snprintf(key,sizeof(key),"PANDA_SIM_CAN%d_BRS", bus);        if ((e=getenv(key))) brs = atoi(e)!=0;
  c->can_speed = (uint16_t)(sp & 0xFFFF);
  c->can_data_speed = (uint16_t)(dsp & 0xFFFF);
  c->canfd_enabled = (uint8_t)fd; c->brs_enabled = (uint8_t)brs;
}

// ================= CAN header (6 bytes) pack/unpack =================
// DLC mapping (classic + CAN FD table, but TX/RX use classic frame)
static inline uint8_t dlc_to_len(uint8_t dlc){
  static const uint8_t map[16] = {0,1,2,3,4,5,6,7,8,12,16,20,24,32,48,64};
  return map[dlc & 0xF];
}

/* equalvalinet dlc_to_len implementation for reference

static uint8_t len_to_dlc(uint8_t len) {
  if (len <= 8) {
    return len;
  }
  if (len <= 24) {
    return 8 + ((len - 8) / 4) + ((len % 4) ? 1 : 0);
  } else {
    return 11 + (len / 16) + ((len % 16) ? 1 : 0);
  }
}
*/

static inline uint8_t len_to_dlc(uint8_t len){
  if (len <= 8) return len;
  if (len <= 12) return 9;
  if (len <= 16) return 10;
  if (len <= 20) return 11;
  if (len <= 24) return 12;
  if (len <= 32) return 13;
  if (len <= 48) return 14;
  return 15;
}

// XOR over header bytes [0..4] plus data bytes [0..len-1]
static inline uint8_t can_checksum_header_plus_data(const uint8_t *hdr_first5, const uint8_t *data, size_t len){
  uint8_t c = 0;
  for (int i = 0; i < 5; i++) c ^= hdr_first5[i];
  for (size_t i = 0; i < len; i++) c ^= data[i];
  return c;
}

// Pack header bytes 0..4, then compute checksum over header[0..4]+data, store at byte 5
static void can_header_pack(uint8_t *out_hdr, uint8_t reserved, uint8_t bus, uint8_t dlc,
                            uint8_t rejected, uint8_t returned, uint8_t extended,
                            uint32_t addr, const uint8_t *data, size_t data_len){
  can_header_t hdr = {0};
  hdr.reserved = reserved & 0x1;
  hdr.bus      = bus & 0x7;
  hdr.data_len_code = dlc & 0xF;

  hdr.rejected = rejected & 0x1;
  hdr.returned = returned & 0x1;
  hdr.extended = extended & 0x1;
  hdr.addr     = addr & 0x1FFFFFFF;

  // compute checksum over (first 5 bytes of header + payload)
  uint8_t tmp[5 + data_len] = {0};
  memcpy(tmp, &hdr, 5);         // first 5 bytes (exclude checksum itself)
  memcpy(tmp + 5, data, data_len);
  hdr.checksum = can_checksum_header_plus_data(tmp, tmp + 5, data_len);

  memcpy(out_hdr, &hdr, sizeof(hdr));
}


// Parse header fields (no checksum check here)
static inline void can_header_parse_nochk(const uint8_t *b6, uint8_t *bus, uint8_t *dlc,
                                          uint8_t *rejected, uint8_t *returned, uint8_t *extended, uint32_t *addr){
  can_header_t *hdr = (can_header_t *)(b6);
  *bus = hdr->bus;
  *dlc = hdr->data_len_code;
  *rejected = hdr->rejected;
  *returned = hdr->returned;
  *extended = hdr->extended;
  *addr = hdr->addr;
}

// Verify checksum against payload data
static inline int can_header_verify(const uint8_t *hdr, const uint8_t *data, size_t data_len){
  uint8_t calc_crc = can_checksum_header_plus_data(hdr, data, data_len);

  if (calc_crc == hdr[5]) {
    return 0;
  } else {
    return -1;
  }
}

// ================= SocketCAN setup & I/O =================
static int can_open(const char *ifname){
  int s = socket(PF_CAN, SOCK_RAW, CAN_RAW);
  if (s<0){ dlog("socketCAN: socket fail %s (%s)", ifname, strerror(errno)); return -1; }
  struct ifreq ifr; memset(&ifr,0,sizeof(ifr)); strncpy(ifr.ifr_name, ifname, IFNAMSIZ-1);
  if (ioctl(s, SIOCGIFINDEX, &ifr) < 0){ dlog("socketCAN: no iface %s", ifname); close(s); return -1; }
  struct sockaddr_can addr = { .can_family = AF_CAN, .can_ifindex = ifr.ifr_ifindex };
  if (bind(s,(struct sockaddr*)&addr,sizeof(addr))<0){ dlog("socketCAN: bind %s failed: %s", ifname, strerror(errno)); close(s); return -1; }

  // enable CAN FD reception (ok if it fails on non-FD interfaces)
  int enable_fd = 1;
  (void)setsockopt(s, SOL_CAN_RAW, CAN_RAW_FD_FRAMES, &enable_fd, sizeof(enable_fd));

  // set nonblocking (use env PANDA_CAN_NONBLOCK=0 to disable)
  int nb = getenv("PANDA_CAN_NONBLOCK") ? atoi(getenv("PANDA_CAN_NONBLOCK")) : 1;
  if (nb) {
    int fl = fcntl(s, F_GETFL, 0);
    fcntl(s, F_SETFL, fl | O_NONBLOCK);
  }
  return s;
}

// ================= Threads =================
// Close everything that's blocking and flip the global flag.
// Only async-signal-safe ops here.
static void on_sigint(int sig) {
  dlog("on_sigint: %d", sig);

  // clear running flag
  g_running = false;

  // stop accepting
  int lf = g_listen_fd;
  g_listen_fd = -1;
  if (lf >= 0) close(lf);

  // drop current client (unblocks recv in socket_client_thread)
  int cf = g_client_fd;
  g_client_fd = -1;
  if (cf >= 0) close(cf);

  // close CAN sockets to unblock can_rx_thread reads
  if (g_ifaces) {
    for (int i = 0; i < g_num_ifaces; i++) {
      if (g_ifaces[i].fd >= 0) {
        close(g_ifaces[i].fd);
        g_ifaces[i].fd = -1;
      }
    }
  }
  dlog("on_sigint exit!");
}

// (A) accept_thread
static void *accept_thread(void *arg){
  (void)arg;
  const char *bind_host = getenv(ENV_BIND);
  if (!bind_host) {
    bind_host="0.0.0.0";
  }
  int port = getenv(ENV_PORT) ? atoi(getenv(ENV_PORT)) : 13337;

  g_listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (g_listen_fd<0) {
    dlog("listen socket fail: %s", strerror(errno));
    exit(1);
  }

  int one = 1;
  setsockopt(g_listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  struct sockaddr_in addr = {0};
  addr.sin_family = AF_INET;
  addr.sin_port = htons((uint16_t)port);
  addr.sin_addr.s_addr = inet_addr(bind_host);
  if (bind(g_listen_fd,(struct sockaddr*)&addr,sizeof(addr)) < 0) {
    dlog("bind %s:%d failed: %s", bind_host, port, strerror(errno));
    exit(1);
  }
  if (listen(g_listen_fd, 4)<0) {
    dlog("listen: %s", strerror(errno));
    exit(1);
  }
  dlog("listening on %s:%d", bind_host, port);

  while (g_running){
    struct sockaddr_in ca;
    socklen_t calen = sizeof(ca);
    int c = accept(g_listen_fd, (struct sockaddr*)&ca, &calen);
    if (c < 0) {
      if (errno==EINTR)
        continue;
      dlog("accept: %s", strerror(errno));
      continue;
    }

    int nodelay=1;
    setsockopt(c, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
    pthread_mutex_lock(&g_client_mu);
    if (g_client_fd != -1) {
      close(g_client_fd);
      g_client_fd = -1;
    }
    g_client_fd = c;
    pthread_cond_broadcast(&g_client_cv);
    pthread_mutex_unlock(&g_client_mu);
    dlog("client connected");
  }
  dlog("accept_thread exit");
  return NULL;
}

// PSCK response helper
static void send_psck_response(int fd, const uint8_t *ack, uint32_t alen, const uint8_t *resp, uint32_t rlen){
  uint8_t hdr[4+1+4+4];
  memcpy(hdr, PSCK_MAGIC, 4); hdr[4]=PSCK_VER;
  put_be32(hdr+5, alen); put_be32(hdr+9, rlen);
  if (write_all(fd, hdr, sizeof(hdr))<0) return;
  uint32_t pay_len = alen + rlen;
  uint8_t *pay = (uint8_t*)malloc(pay_len ? pay_len : 1);
  if (pay_len && pay){
    if (alen) memcpy(pay, ack, alen);
    if (rlen) memcpy(pay+alen, resp, rlen);
  }
  uint32_t crc = crc32_ieee(pay_len?pay:hdr, pay_len);
  uint8_t crcbuf[4]; put_be32(crcbuf, crc);
  if (pay_len) write_all(fd, pay, pay_len);
  write_all(fd, crcbuf, 4);
  free(pay);
}

// (B) socket_client_thread: parse & route
static void *socket_client_thread(void *arg){
  (void)arg;
  while (g_running){
    // wait for client
    pthread_mutex_lock(&g_client_mu);
    while (g_client_fd == -1 && g_running) pthread_cond_wait(&g_client_cv, &g_client_mu);
    int fd = g_client_fd;
    pthread_mutex_unlock(&g_client_mu);
    if (!g_running) break;

    for (;;){
      // PSCK request header
      uint8_t req_hdr[4+1+2+4+4];
      ssize_t r = read_n(fd, req_hdr, sizeof(req_hdr));
      if (r <= 0) break;
      if (memcmp(req_hdr, PSCK_MAGIC, 4)!=0 || req_hdr[4]!=PSCK_VER){ dlog("bad PSCK header"); break; }
      uint16_t hlen = be16(req_hdr+5);
      uint32_t dlen = be32(req_hdr+7);
      uint32_t rlen = be32(req_hdr+11);

      size_t body_len = (size_t)hlen + (size_t)dlen;
      uint8_t *body = (uint8_t*)malloc(body_len + 4);
      if (!body){ dlog("oom"); break; }
      if (read_n(fd, body, body_len + 4) <= 0){ free(body); break; }

      uint32_t expect_crc = be32(body + body_len);
      uint32_t calc_crc = crc32_ieee(body, body_len);
      if (expect_crc != calc_crc){ dlog("crc mismatch"); free(body); break; }

      // SPI header
      if (hlen < 1+1+2+2+1){ dlog("short SPI header"); free(body); break; }
      const uint8_t *spi = body;
      uint8_t sync = spi[0], ep = spi[1];
      uint16_t tx_len = (uint16_t)(spi[2] | (spi[3]<<8));
      uint16_t rx_len = (uint16_t)(spi[4] | (spi[5]<<8));
      uint8_t  chk    = spi[6];
      if (sync != SYNC_BYTE) dlog("WARN: SYNC 0x%02X != 0x%02X", sync, SYNC_BYTE);
      if (HDR_XOR && chk != spi_hdr_chk(spi, 6)) dlog("WARN: SPI hdr checksum mismatch");

      const uint8_t *data = body + hlen;

      // defaults
      uint8_t *ack = NULL, *resp = NULL;
      uint32_t alen = 0, rsz = 0;

      // classify
      bool is_ctrl = (dlen==5 && tx_len==5 && (ep==0x00 || ep==0x80));
      if (is_ctrl){
        uint8_t req = data[0];
        uint16_t p1  = (uint16_t)(data[1] | (data[2]<<8));
        dlog("handling %s ep=0x%02X req=0x%02X rlen=%d", is_ctrl ? "ctrl":"bulk", ep, req, rlen);
        if (req==0xD2){
          health_t h; fill_health(&h);
          rsz = rlen; resp = (uint8_t*)calloc(1, rsz);
          size_t copy = (sizeof(h) < rsz) ? sizeof(h) : rsz;
          memcpy(resp, &h, copy);
          alen = dlen; ack = (uint8_t*)calloc(1, alen);
        } else if (req==0xC2){
          can_health_t ch; fill_can_health(p1 & 0xFF, &ch);
          rsz = rlen; resp = (uint8_t*)calloc(1, rsz);
          size_t copy = (sizeof(ch) < rsz) ? sizeof(ch) : rsz;
          memcpy(resp, &ch, copy);
          alen = dlen; ack = (uint8_t*)calloc(1, alen);
        } else if (req==0xC1){
          char vs = 11;
          size_t vslen = 1;
          rsz = rlen; resp = (uint8_t*)calloc(1, rsz);
          memcpy(resp, &vs, vslen);
          alen = dlen; ack = (uint8_t*)calloc(1, alen);
        } else {
          rsz = rlen; resp = (uint8_t*)calloc(1, rsz);
          alen = dlen; ack = (uint8_t*)calloc(1, alen);
        }

      } else if (tx_len == dlen && rx_len == 0){
        // bulk_write: parse stream of [can_header(6B)+data]
        alen = dlen; ack = (uint8_t*)calloc(1, alen);
        dlog("bulk_write: ep=%d dlen=%u", ep, dlen);
        if (ep == CAN_TX_EP && dlen) {
          size_t off = 0;
          while (off + 6 <= dlen) {
            // peek header
            const uint8_t *hdr = data + off;
            uint8_t bus, dlc, rej, ret, ext; uint32_t addr;
            can_header_parse_nochk(hdr, &bus, &dlc, &rej, &ret, &ext, &addr);
            uint8_t len = dlc_to_len(dlc);
            // FIXME: support CAN FD
            if (len > 8) len = 8; // classic CAN only in this daemon
            if (off + 6 + len > dlen) {
              dlog("bulk_write: truncated CAN frame (need %u bytes payload)", len);
              break;
            }
            const uint8_t *can_data = data + off + sizeof(can_header_t);

            // checksum over header (first 5 bytes) + data
            if (can_header_verify(hdr, can_data, len) != 0){
              dlog("bulk_write: CAN header checksum mismatch (got 0x%02X)", hdr[5]);
              break; // drop remainder of this packet to be safe
            }

            tx_item_t it; memset(&it, 0, sizeof(it));
            it.bus = (int)bus;
            if (len <= 8) {
              it.is_fd = false;
              it.u.cf.can_id  = ext ? (addr | CAN_EFF_FLAG) : (addr & CAN_SFF_MASK);
              it.u.cf.can_dlc = len;
              memcpy(it.u.cf.data, can_data, len);
            } else {
              it.is_fd = true;
              it.u.cfd.can_id = ext ? (addr | CAN_EFF_FLAG) : (addr & CAN_SFF_MASK);
              it.u.cfd.len    = len;            // 0..64
              it.u.cfd.flags  = CANFD_BRS ? CANFD_BRS : 0;
              memset(it.u.cfd.data, 0, sizeof(it.u.cfd.data));
              memcpy(it.u.cfd.data, can_data, len);
            }
            txq_push(&g_can_tx_queue, &it);
            dlog("bulk_write: TX queued bus=%d id=0x%X ext=%u len=%u%s",
                  it.bus, addr, ext, len, it.is_fd ? " (FD)" : "");
            off += 6 + len;
          }
        }
      } else if (tx_len == 0 && dlen == 0){
        // bulk_read: drain CAN_RX_QUEUE (already encoded as header+data)
        rsz = rlen; resp = (uint8_t*)malloc(rsz ? rsz : 1);
        size_t got = fifo_pop_up_to(&g_can_rx_fifo, resp, rsz, READ_BLOCK_MS);
        if (got < rsz){ resp = (uint8_t*)realloc(resp, got); rsz = (uint32_t)got; }
        dlog("bulk_read: got=%u rlen=%u", got, rlen);
        //debug preview
        char data_hex[256] = { 0 };
        hex_preview(data_hex, sizeof(data_hex), resp, got, 64);
      } else {
        // mixed/unhandled
        alen = dlen; ack = (uint8_t*)calloc(1, alen);
        rsz  = rlen; resp = (uint8_t*)calloc(1, rsz);
      }

      send_psck_response(fd, ack, alen, resp, rsz);
      free(ack); free(resp); free(body);
    }

    dlog("client disconnected");
    close(fd);
    pthread_mutex_lock(&g_client_mu);
    if (g_client_fd == fd) g_client_fd = -1;
    pthread_mutex_unlock(&g_client_mu);
  }

  dlog("socket_client_thread exit");
  return NULL;
}

// (C) can_tx_thread: pop TX queue and send via SocketCAN
static void *can_tx_thread(void *arg){
  (void)arg;
  while (g_running){
    tx_item_t it;
    if (!txq_pop(&g_can_tx_queue, &it)) continue; // waits
    if (it.bus < 0 || it.bus >= g_num_ifaces) continue;
    can_iface_t *iface = &g_ifaces[it.bus];
    if (iface->fd < 0) continue;
    if (!it.is_fd) {
      (void)write(iface->fd, &it.u.cf, sizeof(it.u.cf));
    } else {
      (void)write(iface->fd, &it.u.cfd, sizeof(it.u.cfd));
    }
  }
  dlog("can_tx_thread exit");
  return NULL;
}

// (D) can_rx_thread: read SocketCAN, encode header+data, enqueue to CAN_RX_QUEUE
static void *can_rx_thread(void *arg){
  (void)arg;

  // Build pollfd array once (interfaces are static in this daemon)
  int nfd = 0;
  for (int i=0;i<g_num_ifaces;i++) if (g_ifaces[i].fd >= 0) nfd++;
  if (nfd == 0) { dlog("can_rx_thread: no CAN interfaces"); return NULL; }

  struct pollfd *pfds = (struct pollfd*)calloc(nfd, sizeof(*pfds));
  int *idx_map = (int*)calloc(nfd, sizeof(int));
  int k = 0;
  for (int i=0;i<g_num_ifaces;i++) {
    if (g_ifaces[i].fd >= 0) {
      pfds[k].fd = g_ifaces[i].fd;
      pfds[k].events = POLLIN | POLLERR | POLLHUP;
      idx_map[k] = i;   // map poll slot -> iface index
      k++;
    }
  }
  int poll_timeout = getenv("PANDA_CAN_POLL_TIMEOUT_MS") ? atoi(getenv("PANDA_CAN_POLL_TIMEOUT_MS")) : 10;

  union { struct can_frame cf; struct canfd_frame cfd; uint8_t raw[128]; } u;

  while (g_running) {
    int rc = poll(pfds, nfd, poll_timeout);
    if (rc < 0) {
      if (errno == EINTR) continue;
      dlog("can_rx_thread: poll error: %s", strerror(errno));
      break;
    }
    if (rc == 0) continue;  // timeout

    for (int p = 0; p < nfd; p++) {
      if (!(pfds[p].revents & (POLLIN | POLLERR | POLLHUP))) continue;

      int iface_idx = idx_map[p];
      int fd = pfds[p].fd;
      if (fd < 0) continue;

      // Drain all available frames from this fd (nonblocking recommended)
      for (;;) {
        ssize_t n = read(fd, &u, sizeof(u));
        if (n < 0) {
          if (errno == EWOULDBLOCK || errno == EAGAIN || errno == EINTR) break;
          // other error: keep going; poll will tell us again or fd may be closed on shutdown
          break;
        }
        if (n == 0) { // peer closed? shouldn't happen on PF_CAN
          break;
        }
        if (n != CAN_MTU && n != CANFD_MTU) {
          // unexpected size; ignore
          break;
        }

        // Decode common fields
        uint8_t  is_fd = (n == CANFD_MTU) ? 1 : 0;
        uint8_t  len, ext; uint32_t addr; const uint8_t *pdata;

        if (!is_fd) {
          len  = (u.cf.can_dlc > 8) ? 8 : u.cf.can_dlc;
          ext  = (u.cf.can_id & CAN_EFF_FLAG) ? 1 : 0;
          addr = ext ? (u.cf.can_id & CAN_EFF_MASK) : (u.cf.can_id & CAN_SFF_MASK);
          pdata = u.cf.data;
        } else {
          len  = (u.cfd.len > 64) ? 64 : u.cfd.len;
          ext  = (u.cfd.can_id & CAN_EFF_FLAG) ? 1 : 0;
          addr = ext ? (u.cfd.can_id & CAN_EFF_MASK) : (u.cfd.can_id & CAN_SFF_MASK);
          pdata = u.cfd.data;
        }

        // Pack your 6B header + payload and enqueue
        uint8_t bus = (uint8_t)g_ifaces[iface_idx].bus_index;
        uint8_t dlc = len_to_dlc(len);

        uint8_t hdr[6];
        can_header_pack(hdr, 0, bus, dlc, 0, 0, ext, addr, pdata, len);

        uint8_t out[6 + 64];
        memcpy(out, hdr, 6);
        memcpy(out + 6, pdata, len);
        fifo_push(&g_can_rx_fifo, out, 6 + len);

        // Optional debug
        if (LOG_CAN_RX_ENQ) {
          char data_hex[256]; hex_preview(data_hex, sizeof(data_hex), pdata, len, LOG_CAN_RX_BYTES);
          dlog("can_rx: enqueue bus=%u id=0x%X%s len=%u%s csum=0x%02X",
               bus, addr, ext ? " (EFF)" : "", len, is_fd ? " (FD)" : "", hdr[5]);
          // dlog("can_rx: data=[%s]", data_hex);
        }

        // Loop to read more frames from this fd until EAGAIN
      }

      if (pfds[p].revents & (POLLERR | POLLHUP)) {
        // Soft handling: keep running; shutdown will close fds
        // You could mark this fd invalid if desired.
      }
    }
  }

  free(pfds);
  free(idx_map);
  dlog("can_rx_thread exit");
  return NULL;
}

// ================= main =================
int main(void){
  signal(SIGINT,  on_sigint);
  signal(SIGTERM, on_sigint);
  crc32_init();
  fifo_init(&g_can_rx_fifo);
  txq_init(&g_can_tx_queue);

  // env
  SYNC_BYTE = getenv(ENV_SYNC) ? (uint8_t)strtoul(getenv(ENV_SYNC),NULL,0) : 0xAA;
  HDR_XOR   = getenv(ENV_HDRCK) && strcmp(getenv(ENV_HDRCK),"none")==0 ? 0 : 1;
  CAN_RX_EP = getenv(ENV_RXEP) ? (uint8_t)strtoul(getenv(ENV_RXEP),NULL,0) : 0x81;
  CAN_TX_EP = getenv(ENV_TXEP) ? (uint8_t)strtoul(getenv(ENV_TXEP),NULL,0) : 0x03;
  READ_BLOCK_MS = getenv(ENV_RBLKMS) ? atoi(getenv(ENV_RBLKMS)) : 50;
  LOG_CAN_RX_ENQ   = getenv("PANDA_CAN_LOG_RX") ? atoi(getenv("PANDA_CAN_LOG_RX")) : 0;
  if (getenv("PANDA_CAN_LOG_BYTES")) {
    long v = strtol(getenv("PANDA_CAN_LOG_BYTES"), NULL, 10);
    if (v > 0 && v < 4096) LOG_CAN_RX_BYTES = (size_t)v;
  }

  // SocketCAN ifaces
  const char *ifcsv = getenv(ENV_IFACES); if (!ifcsv) ifcsv="vcan1,vcan2,vcan3";
  char *ifs = strdup(ifcsv);
  int num=1; for (char *p=ifs; *p; p++) if (*p==',') num++;
  g_ifaces = (can_iface_t*)calloc(num, sizeof(can_iface_t)); g_num_ifaces=num;
  int idx=0; char *save=NULL; char *tok=strtok_r(ifs,",",&save);
  while (tok && idx<g_num_ifaces) {
    snprintf(g_ifaces[idx].ifname, IFNAMSIZ, "%s", tok);
    g_ifaces[idx].bus_index = idx;
    g_ifaces[idx].fd = can_open(tok);
    dlog("opened socket %s", g_ifaces[idx].ifname);
    idx++; tok=strtok_r(NULL,",",&save);
  }
  free(ifs);

  // threads
  pthread_t th_accept, th_client, th_tx, th_rx;
  pthread_create(&th_accept, NULL, accept_thread, NULL);
  pthread_create(&th_client, NULL, socket_client_thread, NULL);
  pthread_create(&th_tx,     NULL, can_tx_thread, NULL);
  pthread_create(&th_rx,     NULL, can_rx_thread, NULL);

  // wait
  pthread_join(th_accept, NULL);
  g_running=false;
  pthread_cond_broadcast(&g_client_cv);
  pthread_join(th_client, NULL);
  pthread_cancel(th_tx); pthread_cancel(th_rx);
  for (int i=0;i<g_num_ifaces;i++) if (g_ifaces[i].fd>=0) close(g_ifaces[i].fd);
  txq_free(&g_can_tx_queue);
  fifo_free(&g_can_rx_fifo);
  free(g_ifaces);
  return 0;
}
