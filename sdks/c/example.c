/* Minimal C embedding smoke test: starts the broker, verifies the
 * listener accepts a TCP connection, then stops it. */
#include "serengeti.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int main(void) {
  char *error = NULL;
  SerengetiBroker *broker = serengeti_broker_start("{\"port\": 0}", &error);
  if (!broker) {
    fprintf(stderr, "start failed: %s\n", error ? error : "unknown");
    serengeti_string_free(error);
    return 1;
  }

  uint16_t port = serengeti_broker_port(broker);
  const char *host = serengeti_broker_host(broker);
  printf("serengeti %s listening on %s:%u\n", serengeti_version(), host, port);
  if (port == 0 || strcmp(host, "127.0.0.1") != 0) {
    fprintf(stderr, "unexpected address\n");
    serengeti_broker_free(broker);
    return 1;
  }

  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    perror("socket");
    serengeti_broker_free(broker);
    return 1;
  }
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
    perror("connect");
    close(fd);
    serengeti_broker_free(broker);
    return 1;
  }
  close(fd);

  int rc = serengeti_broker_stop(broker);
  if (rc != 0) {
    fprintf(stderr, "stop failed: %s\n", serengeti_broker_last_error(broker));
  }
  serengeti_broker_free(broker);
  return rc == 0 ? 0 : 1;
}
