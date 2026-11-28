#ifndef ZEROTRACK_H
#define ZEROTRACK_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct ZtHandle ZtHandle;
typedef struct ZtRealtimeProducerHandle ZtRealtimeProducerHandle;

/* Status / error codes */
#define ZT_OK                 0
#define ZT_ERR_INVALID_ARG   -1
#define ZT_ERR_CONSENT       -2
#define ZT_ERR_DISABLED      -3
#define ZT_ERR_SAMPLED_OUT   -4
#define ZT_ERR_STORAGE       -5
#define ZT_ERR_PROTO         -6
#define ZT_ERR_PANIC         -99

/* Realtime ABI version & push status codes */
#define ZT_RT_ABI_VERSION              1
#define ZT_RT_ENQUEUED                 0
#define ZT_RT_DROPPED_RING_FULL        1
#define ZT_RT_DROPPED_OVERSIZE         2
#define ZT_RT_DROPPED_CONTENDED        3
#define ZT_RT_DROPPED_CONSENT_DISABLED 4
#define ZT_RT_DROPPED_INVALID_ARG      5
#define ZT_RT_CLOSED                   6
#define ZT_RT_NOT_ENABLED              7

/* Priority (Core track API strictly accepts 0..=2; BestEffort = 3 is Realtime-only) */
#define ZT_PRIORITY_CRITICAL  0
#define ZT_PRIORITY_URGENT    1
#define ZT_PRIORITY_NORMAL    2

typedef struct ZtRealtimeConfigC {
    uint32_t struct_size;
    uint32_t version;
    uint8_t  enabled;
    uint8_t  prefault_pages;
    uint8_t  lane_count;
    uint8_t  max_cas_retries;
    uint32_t ring_slots;
    uint32_t max_payload_bytes;
    uint32_t drain_batch_size;
    uint32_t drain_active_interval_ms;
    uint32_t drain_idle_interval_ms;
    uint32_t max_events_per_sec;
    uint32_t max_bytes_per_sec;
    uint32_t drop_summary_interval_ms;
} ZtRealtimeConfigC;

typedef struct ZtRealtimeStatsC {
    uint32_t struct_size;
    uint32_t version;
    uint64_t enqueued;
    uint64_t drained_committed;
    uint64_t dropped_ring_full;
    uint64_t dropped_oversize;
    uint64_t dropped_contended;
    uint64_t dropped_consent_disabled;
    uint64_t dropped_closed;
    uint64_t dropped_invalid_arg;
    uint64_t dropped_rate_limited;
    uint64_t dropped_filtered;
    uint64_t dropped_store_err;
    uint32_t ring_capacity;
    uint32_t high_watermark;
} ZtRealtimeStatsC;

/* NetworkType */
#define ZT_NET_OFFLINE        0
#define ZT_NET_WIFI           1
#define ZT_NET_CELLULAR_FAST  2
#define ZT_NET_CELLULAR_SLOW  3
#define ZT_NET_ETHERNET       4

/* AppLifecycle */
#define ZT_LIFE_FOREGROUND    0
#define ZT_LIFE_BACKGROUND    1
#define ZT_LIFE_TERMINATING   2

/* Directive kind */
#define ZT_DIR_IDLE           0
#define ZT_DIR_WAIT           1
#define ZT_DIR_SEND_BATCH     2
#define ZT_DIR_REFRESH_AUTH   3

typedef struct ZtDirective {
    uint8_t  kind;
    uint8_t  background_safe;
    uint16_t _pad;
    uint32_t timeout_ms;
    uint64_t wake_gen;
    uint64_t delay_ms;
    uint64_t lease_gen;
    uint8_t  batch_digest[32];
    char    *endpoint_url;   /* NUL-terminated UTF-8, NULL unless ZT_DIR_SEND_BATCH */
    uint8_t *body_ptr;       /* BatchEnvelope bytes, NULL unless ZT_DIR_SEND_BATCH */
    size_t   body_len;
} ZtDirective;

int32_t zt_open(
    const char    *root_dir,
    const char    *process_tag,
    const char    *app_id,
    const char    *endpoint_url,
    uint16_t       key_id,
    const uint8_t *device_key_ptr,
    size_t         device_key_len,
    const uint8_t *config_pub_key_32, /* optional, may be NULL */
    ZtHandle     **out_handle
);

void zt_close(ZtHandle *handle);

int32_t zt_install_id(ZtHandle *handle, uint8_t out_16[16]);
int32_t zt_set_user_id(ZtHandle *handle, const char *user_id);
int32_t zt_set_auth_token(ZtHandle *handle, const uint8_t *token_ptr, size_t token_len);
int32_t zt_set_consent(ZtHandle *handle, uint8_t enabled);
int32_t zt_update_env(ZtHandle *handle, uint8_t network_type, uint8_t lifecycle, uint8_t low_power);

int32_t zt_track(
    ZtHandle      *handle,
    const char    *table_name,
    uint8_t        priority,
    const uint8_t *payload_ptr,
    size_t         payload_len,
    uint64_t      *out_seq
);

int32_t zt_flush(ZtHandle *handle);
int32_t zt_purge_all(ZtHandle *handle, uint8_t reset_install_id);

int32_t zt_next_directive(ZtHandle *handle, ZtDirective *out_dir);
void    zt_free_directive(ZtDirective *dir);

int32_t zt_report_committed(
    ZtHandle      *handle,
    uint64_t       lease_gen,
    const uint8_t  acked_digest_32[32],
    int64_t        server_ts_ms,
    const uint8_t *signed_cfg_ptr,
    size_t         signed_cfg_len,
    uint32_t       latency_ms
);

int32_t zt_report_retryable(
    ZtHandle *handle,
    uint64_t  lease_gen,
    uint16_t  http_status,
    uint64_t  retry_after_ms,
    uint32_t  latency_ms
);

int32_t zt_report_payload_too_large(ZtHandle *handle, uint64_t lease_gen, size_t failed_body_len);
int32_t zt_report_schema_invalid(ZtHandle *handle, uint64_t lease_gen, uint16_t http_status);
int32_t zt_report_auth_expired(ZtHandle *handle, uint64_t lease_gen);
int32_t zt_report_auth_refreshed(ZtHandle *handle, uint8_t ok);
int32_t  zt_set_endpoints(ZtHandle *handle, const char *comma_separated_urls);
int32_t  zt_set_max_concurrency(ZtHandle *handle, uint8_t max_concurrency);
uint32_t zt_in_flight_count(ZtHandle *handle);
uint8_t  zt_has_dispatchable_work(ZtHandle *handle);
uint64_t zt_core_pending_bytes(ZtHandle *handle);

/* Wait-free realtime logging (Tier-1 C/C++ RTC hot-path API) */
int32_t zt_open_with_realtime(
    const char              *root_dir,
    const char              *process_tag,
    const char              *app_id,
    const char              *endpoint_url,
    uint16_t                 key_id,
    const uint8_t           *device_key_ptr,
    size_t                   device_key_len,
    const uint8_t           *config_pub_key_32,
    const ZtRealtimeConfigC *rt_cfg_ptr,
    ZtHandle               **out_handle
);

int32_t zt_register_realtime_table(
    ZtHandle   *handle,
    const char *table_name,
    uint32_t   *out_table_id
);

ZtRealtimeProducerHandle *zt_handle_acquire_realtime(ZtHandle *handle);
void zt_realtime_close_admission(ZtRealtimeProducerHandle *rt);
void zt_realtime_handle_release(ZtRealtimeProducerHandle *rt);

int32_t zt_track_realtime_handle_id(
    const ZtRealtimeProducerHandle *rt,
    uint32_t                        table_id,
    const uint8_t                  *payload_ptr,
    size_t                          payload_len,
    int64_t                         timestamp_ms,
    uint32_t                        lane_hint
);

int32_t zt_track_realtime_handle(
    const ZtRealtimeProducerHandle *rt,
    const uint8_t                  *table_ptr,
    size_t                          table_len,
    const uint8_t                  *payload_ptr,
    size_t                          payload_len,
    int64_t                         timestamp_ms,
    uint32_t                        lane_hint
);

int32_t zt_realtime_stats(
    const ZtRealtimeProducerHandle *rt,
    ZtRealtimeStatsC               *out_stats
);

#ifdef __cplusplus
}
#endif

#endif /* ZEROTRACK_H */
