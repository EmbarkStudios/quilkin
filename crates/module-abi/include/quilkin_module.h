#ifndef QUILKIN_MODULE_H
#define QUILKIN_MODULE_H
#include <stddef.h>
#include <stdint.h>

#define QLK_ABI_MAJOR 1
#define QLK_ABI_MINOR 0

typedef struct qlk_module qlk_module; /* process-wide, module-owned */
typedef struct qlk_worker qlk_worker; /* per-worker, module-owned */
typedef struct qlk_host qlk_host;     /* host-owned, passed to calls */

typedef int32_t qlk_status;

#define QLK_OK 0
#define QLK_ERR_CONFIG -1
#define QLK_ERR_VERSION -2
#define QLK_ERR_INTERNAL -3
#define QLK_ERR_NO_ROOM -4 /* grow() cannot satisfy the request */

typedef uint8_t qlk_verdict;

#define QLK_FORWARD 0
#define QLK_DROP 1
#define QLK_REPLY 2
#define QLK_DEFER 3 /* reserved, phase 5 */

typedef struct {
    uint8_t is_v6;
    uint8_t _pad0;
    uint16_t port;    /* host byte order */
    uint8_t addr[16]; /* v4 occupies addr[0..4] */
} qlk_addr;

/* A UDP payload plus the room around it. The module may move data and
len freely within [data - head_avail, data + len + tail_avail] with
no host call. Anything beyond that needs grow(). */
typedef struct {
    uint8_t* data;
    uint32_t len;
    uint32_t head_avail;
    uint32_t tail_avail;
    uint32_t dest_count; /* written by the routing callbacks */
    qlk_addr peer;       /* client on read, server on write */
    uint64_t session;    /* 0 until a session exists */
    void* session_user;  /* module slot, see session_set_user */
    qlk_verdict verdict;
    uint8_t drop_reason; /* module-defined, surfaced as a metric label */
    uint8_t _pad1[6];    /* reserved; see the ABI policy */
} qlk_packet;

/* N may be 1. Costs nothing extra; epoll hands over what it has,
AF_XDP hands over a whole slab. */
typedef struct {
    qlk_packet* packets;
    uint32_t count;
    uint32_t worker_id;
    uint64_t now_nanos; /* sampled once per batch, no syscall per packet */
} qlk_batch;

/* Host -> module. Filled by the host, valid for the module's lifetime. */
typedef struct {
    uint32_t size; /* sizeof(qlk_host_vtable); grows only by appending */
    /* Routing. Append destinations to the packet; return how many were added.*/
    uint32_t (*route_by_token)(qlk_host*, qlk_packet*, const uint8_t*, size_t);
    uint32_t (*route_all)(qlk_host*, qlk_packet*);
    int32_t (*dest_push)(qlk_host*, qlk_packet*, const qlk_addr*);
    size_t (*endpoint_count)(qlk_host*);
    int32_t (*endpoint_at)(qlk_host*, size_t, qlk_addr*);
    /* Buffer growth beyond head_avail/tail_avail. Updates data and the
    avail fields on success; QLK_ERR_NO_ROOM on a fixed AF_XDP frame. */
    qlk_status (*grow)(qlk_host*, qlk_packet*, uint32_t head, uint32_t tail);
    /* Per-session storage. drop() runs when the session expires. */
    void (*session_set_user)(qlk_host*, uint64_t session, void* user,
                             void (*drop)(void*));
    /* Metrics. Registered at init with their label values already bound;
        the hot path writes through the returned pointer with no call. */
    uint64_t* (*counter_register)(qlk_host*, const char* name, const char* help,
                                  const char* const* labels, size_t nlabels);
    uint32_t (*histogram_register)(qlk_host*, const char* name,
                                   const char* help, const double* buckets,
                                   size_t nbuckets);
    void (*histogram_observe)(qlk_host*, uint32_t handle, double value);
    void (*log)(qlk_host*, int32_t level, const char* msg, size_t len);
} qlk_host_vtable;

/* ---- Module -> host. Every symbol below is required. ---- */
uint32_t qlk_abi_version(void); /* (QLK_ABI_MAJOR << 16) | QLK_ABI_MINOR */
const char* qlk_module_describe(void); /* static JSON: name, version, config
schema */
qlk_status qlk_module_new(const qlk_host_vtable* vt, qlk_host* host,
                          const uint8_t* cfg, size_t cfg_len, qlk_module** out,
                          const char** err);
qlk_status qlk_module_reconfigure(qlk_module*, const uint8_t* cfg,
                                  size_t cfg_len, const char** err);
qlk_status qlk_worker_new(qlk_module*, uint32_t worker_id, qlk_worker** out);
void qlk_on_client(qlk_worker*, qlk_batch*);
void qlk_on_server(qlk_worker*, qlk_batch*);
void qlk_worker_free(qlk_worker*);
void qlk_module_free(qlk_module*);
void qlk_string_free(char*); /* frees err strings the module returned
                              */
#endif
