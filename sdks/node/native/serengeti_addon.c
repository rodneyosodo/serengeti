/*
 * Minimal Node-API shim that loads libserengeti at runtime (dlopen), so
 * the addon does not need to be rebuilt against a particular library
 * path. Exposes start(configJson, libraryPath), stop(handle), destroy(handle).
 */
#define NAPI_VERSION 8
#define NODE_GYP_MODULE_NAME serengeti_addon
#include <node_api.h>

#include <dlfcn.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct SerengetiBroker SerengetiBroker;
typedef SerengetiBroker *(*start_fn)(const char *, char **);
typedef uint16_t (*port_fn)(const SerengetiBroker *);
typedef const char *(*host_fn)(const SerengetiBroker *);
typedef const char *(*last_error_fn)(const SerengetiBroker *);
typedef int (*stop_fn)(SerengetiBroker *);
typedef void (*free_fn)(SerengetiBroker *);
typedef void (*string_free_fn)(char *);
typedef const char *(*version_fn)(void);

static void *g_library = NULL;
static start_fn g_start = NULL;
static port_fn g_port = NULL;
static host_fn g_host = NULL;
static last_error_fn g_last_error = NULL;
static stop_fn g_stop = NULL;
static free_fn g_free = NULL;
static string_free_fn g_string_free = NULL;
static version_fn g_version = NULL;

typedef struct {
  SerengetiBroker *broker;
} HandleBox;

static int load_symbols(const char *library_path, char *error,
                        size_t error_len) {
  if (g_library != NULL) {
    return 0;
  }
  const char *candidates[4];
  int count = 0;
  if (library_path != NULL && library_path[0] != '\0') {
    candidates[count++] = library_path;
  }
  candidates[count++] = "libserengeti.so";
  candidates[count++] = "libserengeti.dylib";
  candidates[count++] = "serengeti.dll";

  char first_error[512] = {0};
  for (int i = 0; i < count; i++) {
    g_library = dlopen(candidates[i], RTLD_NOW | RTLD_LOCAL);
    if (g_library != NULL) {
      break;
    }
    const char *dl_error = dlerror();
    if (i == 0 && dl_error != NULL) {
      snprintf(first_error, sizeof(first_error), "%s", dl_error);
    }
  }
  if (g_library == NULL) {
    snprintf(error, error_len, "could not load libserengeti: %s",
             first_error[0] ? first_error : "dlopen failed");
    return -1;
  }

#define LOAD_SYMBOL(slot, symbol)                                              \
  do {                                                                         \
    void *raw = dlsym(g_library, #symbol);                                     \
    if (raw == NULL) {                                                         \
      snprintf(error, error_len, "missing symbol %s", #symbol);                \
      dlclose(g_library);                                                      \
      g_library = NULL;                                                        \
      return -1;                                                               \
    }                                                                          \
    memcpy(&(slot), &raw, sizeof(raw));                                        \
  } while (0)

  LOAD_SYMBOL(g_start, serengeti_broker_start);
  LOAD_SYMBOL(g_port, serengeti_broker_port);
  LOAD_SYMBOL(g_host, serengeti_broker_host);
  LOAD_SYMBOL(g_last_error, serengeti_broker_last_error);
  LOAD_SYMBOL(g_stop, serengeti_broker_stop);
  LOAD_SYMBOL(g_free, serengeti_broker_free);
  LOAD_SYMBOL(g_string_free, serengeti_string_free);
  LOAD_SYMBOL(g_version, serengeti_version);
#undef LOAD_SYMBOL
  return 0;
}

static napi_value throw_error(napi_env env, const char *message) {
  napi_throw_error(env, NULL, message != NULL ? message : "serengeti error");
  return NULL;
}

static int read_string_arg(napi_env env, napi_value value, char **out) {
  *out = NULL;
  napi_valuetype type;
  if (napi_typeof(env, value, &type) != napi_ok) {
    return -1;
  }
  if (type == napi_undefined || type == napi_null) {
    return 0;
  }
  if (type != napi_string) {
    return -1;
  }
  size_t length = 0;
  if (napi_get_value_string_utf8(env, value, NULL, 0, &length) != napi_ok) {
    return -1;
  }
  char *buffer = (char *)malloc(length + 1);
  if (buffer == NULL) {
    return -1;
  }
  size_t written = 0;
  if (napi_get_value_string_utf8(env, value, buffer, length + 1, &written) !=
      napi_ok) {
    free(buffer);
    return -1;
  }
  *out = buffer;
  return 0;
}

static void finalize_handle(napi_env env, void *data, void *hint) {
  (void)env;
  (void)hint;
  HandleBox *box = (HandleBox *)data;
  if (box == NULL) {
    return;
  }
  if (box->broker != NULL && g_free != NULL) {
    g_free(box->broker);
    box->broker = NULL;
  }
  free(box);
}

static napi_value start_broker(napi_env env, napi_callback_info info) {
  size_t argc = 2;
  napi_value argv[2];
  if (napi_get_cb_info(env, info, &argc, argv, NULL, NULL) != napi_ok) {
    return throw_error(env, "failed to read arguments");
  }
  char *config_json = NULL;
  char *library_path = NULL;
  if (argc >= 1 && read_string_arg(env, argv[0], &config_json) != 0) {
    return throw_error(env, "config JSON must be a string");
  }
  if (argc >= 2 && read_string_arg(env, argv[1], &library_path) != 0) {
    free(config_json);
    return throw_error(env, "library path must be a string or null");
  }

  char load_error[1024] = {0};
  if (load_symbols(library_path, load_error, sizeof(load_error)) != 0) {
    free(config_json);
    free(library_path);
    return throw_error(env, load_error);
  }
  free(library_path);

  char *start_error = NULL;
  SerengetiBroker *handle = g_start(config_json, &start_error);
  free(config_json);
  if (handle == NULL) {
    napi_throw_error(env, NULL,
                     start_error != NULL ? start_error
                                         : "failed to start broker");
    if (start_error != NULL) {
      g_string_free(start_error);
    }
    return NULL;
  }
  if (start_error != NULL) {
    g_string_free(start_error);
  }

  HandleBox *box = (HandleBox *)malloc(sizeof(HandleBox));
  if (box == NULL) {
    g_free(handle);
    return throw_error(env, "out of memory");
  }
  box->broker = handle;

  napi_value external;
  if (napi_create_external(env, box, finalize_handle, NULL, &external) !=
      napi_ok) {
    g_free(handle);
    free(box);
    return throw_error(env, "failed to create handle");
  }

  const char *host = g_host(handle);
  const char *version = g_version();
  napi_value result;
  napi_value port_value;
  napi_value host_value;
  napi_value version_value;
  napi_create_object(env, &result);
  napi_create_uint32(env, (uint32_t)g_port(handle), &port_value);
  napi_create_string_utf8(env, host != NULL ? host : "", NAPI_AUTO_LENGTH,
                          &host_value);
  napi_create_string_utf8(env, version != NULL ? version : "", NAPI_AUTO_LENGTH,
                          &version_value);
  napi_set_named_property(env, result, "handle", external);
  napi_set_named_property(env, result, "port", port_value);
  napi_set_named_property(env, result, "host", host_value);
  napi_set_named_property(env, result, "version", version_value);
  return result;
}

static HandleBox *get_box(napi_env env, napi_value value) {
  napi_valuetype type;
  if (napi_typeof(env, value, &type) != napi_ok || type != napi_external) {
    napi_throw_type_error(env, NULL, "expected a native broker handle");
    return NULL;
  }
  void *data = NULL;
  if (napi_get_value_external(env, value, &data) != napi_ok || data == NULL) {
    napi_throw_type_error(env, NULL, "invalid native broker handle");
    return NULL;
  }
  return (HandleBox *)data;
}

static napi_value stop_broker(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  if (napi_get_cb_info(env, info, &argc, argv, NULL, NULL) != napi_ok ||
      argc < 1) {
    return throw_error(env, "missing broker handle");
  }
  HandleBox *box = get_box(env, argv[0]);
  if (box == NULL) {
    return NULL;
  }
  if (box->broker != NULL) {
    int rc = g_stop(box->broker);
    if (rc != 0) {
      const char *message = g_last_error(box->broker);
      return throw_error(env,
                         message != NULL ? message : "failed to stop broker");
    }
  }
  napi_value undefined;
  napi_get_undefined(env, &undefined);
  return undefined;
}

static napi_value destroy_broker(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  if (napi_get_cb_info(env, info, &argc, argv, NULL, NULL) != napi_ok ||
      argc < 1) {
    return throw_error(env, "missing broker handle");
  }
  HandleBox *box = get_box(env, argv[0]);
  if (box == NULL) {
    return NULL;
  }
  if (box->broker != NULL) {
    SerengetiBroker *handle = box->broker;
    box->broker = NULL;
    g_free(handle);
  }
  napi_value undefined;
  napi_get_undefined(env, &undefined);
  return undefined;
}

static napi_value library_version(napi_env env, napi_callback_info info) {
  size_t argc = 1;
  napi_value argv[1];
  if (napi_get_cb_info(env, info, &argc, argv, NULL, NULL) != napi_ok) {
    return throw_error(env, "failed to read arguments");
  }
  char *library_path = NULL;
  if (argc >= 1 && read_string_arg(env, argv[0], &library_path) != 0) {
    return throw_error(env, "library path must be a string or null");
  }
  char load_error[1024] = {0};
  if (load_symbols(library_path, load_error, sizeof(load_error)) != 0) {
    free(library_path);
    return throw_error(env, load_error);
  }
  free(library_path);
  const char *version = g_version();
  napi_value result;
  napi_create_string_utf8(env, version != NULL ? version : "", NAPI_AUTO_LENGTH,
                          &result);
  return result;
}

static napi_value init(napi_env env, napi_value exports) {
  napi_value start_fn;
  napi_value stop_fn;
  napi_value destroy_fn;
  napi_value version_fn;
  napi_create_function(env, "start", NAPI_AUTO_LENGTH, start_broker, NULL,
                       &start_fn);
  napi_create_function(env, "stop", NAPI_AUTO_LENGTH, stop_broker, NULL,
                       &stop_fn);
  napi_create_function(env, "destroy", NAPI_AUTO_LENGTH, destroy_broker, NULL,
                       &destroy_fn);
  napi_create_function(env, "version", NAPI_AUTO_LENGTH, library_version, NULL,
                       &version_fn);
  napi_set_named_property(env, exports, "start", start_fn);
  napi_set_named_property(env, exports, "stop", stop_fn);
  napi_set_named_property(env, exports, "destroy", destroy_fn);
  napi_set_named_property(env, exports, "version", version_fn);
  return exports;
}

NAPI_MODULE(NODE_GYP_MODULE_NAME, init)
