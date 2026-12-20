/*
 * Serengeti embedded MQTT broker C ABI.
 *
 * Build the shared library with:
 *   cargo build --release -p serengeti-ffi
 * which produces libserengeti.so / libserengeti.dylib / serengeti.dll
 * (and a static libserengeti.a) in target/release.
 *
 * Typical use:
 *   char *error = NULL;
 *   SerengetiBroker *broker = serengeti_broker_start("{\"port\":0}", &error);
 *   if (!broker) { fprintf(stderr, "%s\n", error);
 * serengeti_string_free(error); } uint16_t port =
 * serengeti_broker_port(broker);
 *   // connect MQTT clients to the host returned by serengeti_broker_host()
 *   // and the actual port above.
 *   serengeti_broker_free(broker);
 */
#ifndef SERENGETI_H
#define SERENGETI_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct SerengetiBroker SerengetiBroker;

/*
 * Start an embedded broker from a JSON config string. Pass NULL or "" for
 * defaults (host 127.0.0.1, port 0 = OS-assigned, in-memory storage, no auth).
 *
 * Supported keys (all optional, snake_case):
 *   host, port, buffer_size, socket_backlog, max_read_buffer_size,
 *   max_retained_buffer_size, max_packet_errors, message_send_timeout,
 *   worker_threads, auth_file, storage_path
 *
 * Returns NULL on failure. If error_out is non-NULL it receives a
 * heap-allocated message; release it with serengeti_string_free().
 */
SerengetiBroker *serengeti_broker_start(const char *config_json,
                                        char **error_out);

/* Actual bound TCP port, or 0 when broker is NULL. */
uint16_t serengeti_broker_port(const SerengetiBroker *broker);

/* Configured host string owned by the handle (valid until free), or NULL. */
const char *serengeti_broker_host(const SerengetiBroker *broker);

/* Last error from serengeti_broker_stop(), or NULL. Owned by the handle. */
const char *serengeti_broker_last_error(const SerengetiBroker *broker);

/* Gracefully stop the broker. Returns 0 on success, -1 on error.
 * The handle remains valid and must still be freed. */
int serengeti_broker_stop(SerengetiBroker *broker);

/* Stop (if running) and free the handle. NULL is a no-op. */
void serengeti_broker_free(SerengetiBroker *broker);

/* Release a string returned via error_out. NULL is a no-op. */
void serengeti_string_free(char *string);

/* Library version as a static NUL-terminated string. */
const char *serengeti_version(void);

#ifdef __cplusplus
}
#endif

#endif /* SERENGETI_H */
