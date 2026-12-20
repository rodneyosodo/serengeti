/* Run an embedded Serengeti broker (C ABI) for benchmark/compare.sh. */
#define _POSIX_C_SOURCE 200809L

#include "serengeti.h"

#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static volatile sig_atomic_t stop_requested = 0;

static void handle_signal(int sig) {
  (void)sig;
  stop_requested = 1;
}

int main(int argc, char **argv) {
  const char *host = "127.0.0.1";
  int port = 1883;
  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) {
      host = argv[++i];
    } else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
      port = atoi(argv[++i]);
    }
  }

  char config[256];
  snprintf(config, sizeof(config), "{\"host\":\"%s\",\"port\":%d}", host, port);
  char *error = NULL;
  SerengetiBroker *broker = serengeti_broker_start(config, &error);
  if (broker == NULL) {
    fprintf(stderr, "failed to start broker: %s\n", error ? error : "unknown");
    serengeti_string_free(error);
    return 1;
  }

  struct sigaction action;
  memset(&action, 0, sizeof(action));
  action.sa_handler = handle_signal;
  sigemptyset(&action.sa_mask);
  sigaction(SIGTERM, &action, NULL);
  sigaction(SIGINT, &action, NULL);

  printf("listening %s:%u\n", serengeti_broker_host(broker),
         serengeti_broker_port(broker));
  fflush(stdout);

  while (!stop_requested) {
    struct timespec pause = {0, 100 * 1000 * 1000};
    nanosleep(&pause, NULL);
  }

  int rc = serengeti_broker_stop(broker);
  if (rc != 0) {
    fprintf(stderr, "failed to stop broker: %s\n",
            serengeti_broker_last_error(broker));
  }
  serengeti_broker_free(broker);
  return rc == 0 ? 0 : 1;
}
