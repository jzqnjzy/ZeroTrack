#ifndef ZEROTRACK_SDK_H
#define ZEROTRACK_SDK_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct ZtSdkHandle ZtSdkHandle;

/* Status / error codes */
#define ZT_SDK_OK                   0
#define ZT_SDK_ERR_INVALID_ARG     -1
#define ZT_SDK_ERR_CONSENT         -2
#define ZT_SDK_ERR_DISABLED        -3
#define ZT_SDK_ERR_SAMPLED_OUT     -4
#define ZT_SDK_ERR_STORAGE         -5
#define ZT_SDK_ERR_PROTO           -6
#define ZT_SDK_ERR_TIMEOUT         -7
#define ZT_SDK_ERR_NOT_READY       -8
#define ZT_SDK_ERR_PANIC          -99

/* Priority (Core track API: 0..=2) */
#define ZT_SDK_PRIORITY_CRITICAL    0
#define ZT_SDK_PRIORITY_URGENT      1
#define ZT_SDK_PRIORITY_NORMAL      2

/* Realtime push status */
#define ZT_SDK_RT_ENQUEUED                  0
#define ZT_SDK_RT_DROPPED_RING_FULL         1
#define ZT_SDK_RT_DROPPED_OVERSIZE          2
#define ZT_SDK_RT_DROPPED_CONTENDED         3
#define ZT_SDK_RT_DROPPED_CONSENT_DISABLED  4
#define ZT_SDK_RT_DROPPED_INVALID_ARG       5
#define ZT_SDK_RT_CLOSED                    6
#define ZT_SDK_RT_NOT_ENABLED               7

/* NetworkType */
#define ZT_SDK_NET_OFFLINE          0
#define ZT_SDK_NET_WIFI             1
#define ZT_SDK_NET_CELLULAR_FAST    2
#define ZT_SDK_NET_CELLULAR_SLOW    3
#define ZT_SDK_NET_ETHERNET         4

/* AppLifecycle */
#define ZT_SDK_LIFE_FOREGROUND      0
#define ZT_SDK_LIFE_BACKGROUND      1
#define ZT_SDK_LIFE_TERMINATING     2

#define ZT_SDK_ABI_VERSION          1

typedef struct ZtSdkConfig {
    uint32_t       struct_size;                /* sizeof(ZtSdkConfig) */
    uint32_t       abi_version;                /* ZT_SDK_ABI_VERSION (1) */
    const char    *root_dir;                   /* Local persistent spool directory (required) */
    const char    *process_tag;                /* Process/instance tag, NULL -> "main" */
    const char    *app_id;                     /* ZeroTrack app_id (required) */
    const char    *endpoint_url;               /* Primary ingest URL (required) */
    const char    *fallback_urls;              /* Comma-separated fallback URLs (optional, may be NULL) */
    uint16_t       key_id;                     /* Device key id (default 1 if 0) */
    uint16_t       _pad0;
    const uint8_t *device_key_ptr;             /* Device key bytes (required, >= 1 byte) */
    size_t         device_key_len;
    const uint8_t *config_pub_key_32;          /* Optional 32-byte Ed25519 remote config verify key */
    uint8_t        enable_realtime;            /* 1 = enable wait-free Realtime channel */
    uint8_t        max_upload_concurrency;     /* 0 = default (2), clamped 1..=4 */
    uint8_t        initial_consent;            /* 1 = consent granted (default), 0 = paused */
    uint8_t        _pad1;
    uint32_t       realtime_max_payload_bytes; /* 0 = default (4096) */
    uint64_t       max_disk_bytes;             /* 0 = default */
} ZtSdkConfig;

typedef struct ZtSdkStats {
    uint32_t struct_size;
    uint32_t abi_version;
    uint64_t batches_ok;
    uint64_t batches_err;
    uint64_t wire_bytes_sent;
    uint64_t pending_bytes;
    uint64_t core_pending_bytes;
    uint32_t in_flight;
    uint32_t last_rtt_ms;
    uint64_t realtime_enqueued;
    uint64_t realtime_dropped;
    uint32_t driver_restarts;
    uint8_t  driver_alive;
    uint8_t  _pad[3];
} ZtSdkStats;

/* Initialize a self-contained ZeroTrack native SDK instance (starts background uploader). */
int32_t zt_sdk_init(const ZtSdkConfig *cfg, ZtSdkHandle **out_handle);

/* Read 16-byte persistent install_id. */
int32_t zt_sdk_install_id(ZtSdkHandle *handle, uint8_t out_16[16]);

/* Set user_id attached to subsequent events. */
int32_t zt_sdk_set_user_id(ZtSdkHandle *handle, const char *user_id);

/* Toggle user privacy consent (0 = stop tracking & uploading; 1 = resume). */
int32_t zt_sdk_set_consent(ZtSdkHandle *handle, uint8_t enabled);

/* Update environment hints (network type, lifecycle, low_power). */
int32_t zt_sdk_update_env(ZtSdkHandle *handle, uint8_t net_type, uint8_t lifecycle, uint8_t low_power);

/* Track a durable Core event (priority: ZT_SDK_PRIORITY_*). */
int32_t zt_sdk_track(
    ZtSdkHandle   *handle,
    const char    *table_name,
    uint8_t        priority,
    const uint8_t *payload_ptr,
    size_t         payload_len,
    uint64_t      *out_seq
);

/* Register a Realtime table name -> table_id for wait-free hot-path logging. */
int32_t zt_sdk_register_realtime_table(
    ZtSdkHandle *handle,
    const char  *table_name,
    uint32_t    *out_table_id
);

/* Track a BestEffort event on the wait-free Realtime channel (returns ZT_SDK_RT_*). */
int32_t zt_sdk_track_realtime(
    ZtSdkHandle   *handle,
    uint32_t       table_id,
    const uint8_t *payload_ptr,
    size_t         payload_len,
    int64_t        timestamp_ms
);

/* Erase all buffered local data (and optionally reset install_id). */
int32_t zt_sdk_purge_all(ZtSdkHandle *handle, uint8_t reset_install_id);

/* Read current uploader and queue stats snapshot. */
int32_t zt_sdk_stats(ZtSdkHandle *handle, ZtSdkStats *out_stats);

/* Trigger flush and block up to timeout_ms until pending Core batches drain.
 * Returns ZT_SDK_OK if drained, ZT_SDK_ERR_TIMEOUT if pending data remains. */
int32_t zt_sdk_flush(ZtSdkHandle *handle, uint32_t timeout_ms);

/* Drain up to drain_timeout_ms, stop background uploader, and free handle. */
void zt_sdk_shutdown(ZtSdkHandle *handle, uint32_t drain_timeout_ms);

#ifdef __cplusplus
}
#endif

#endif /* ZEROTRACK_SDK_H */
