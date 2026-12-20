/* End-to-end C SDK test: starts the embedded broker, connects two raw MQTT
 * 3.1.1 clients over TCP, subscribes QoS 1, publishes a message and verifies
 * delivery. */
#define _POSIX_C_SOURCE 200809L

#include "serengeti.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

static int write_all(int fd, const uint8_t *data, size_t len) {
  while (len > 0) {
    ssize_t n = send(fd, data, len, 0);
    if (n <= 0) {
      return -1;
    }
    data += (size_t)n;
    len -= (size_t)n;
  }
  return 0;
}

static int read_exact(int fd, uint8_t *buf, size_t len) {
  while (len > 0) {
    ssize_t n = recv(fd, buf, len, 0);
    if (n <= 0) {
      return -1;
    }
    buf += (size_t)n;
    len -= (size_t)n;
  }
  return 0;
}

static size_t append_string(uint8_t *buf, size_t pos, const char *str) {
  size_t len = strlen(str);
  if (len > 65535) {
    return pos;
  }
  buf[pos++] = (uint8_t)((len >> 8) & 0xff);
  buf[pos++] = (uint8_t)(len & 0xff);
  memcpy(buf + pos, str, len);
  return pos + len;
}

static int send_packet(int fd, uint8_t header, const uint8_t *body,
                       size_t body_len) {
  uint8_t frame[1024];
  size_t pos = 0;
  if (body_len + 5 > sizeof(frame)) {
    return -1;
  }
  frame[pos++] = header;
  size_t len = body_len;
  do {
    uint8_t byte = (uint8_t)(len % 128);
    len /= 128;
    if (len > 0) {
      byte |= 0x80;
    }
    frame[pos++] = byte;
  } while (len > 0);
  memcpy(frame + pos, body, body_len);
  pos += body_len;
  return write_all(fd, frame, pos);
}

static int read_packet(int fd, uint8_t *header, uint8_t *body, size_t cap,
                       size_t *body_len) {
  uint8_t first;
  if (read_exact(fd, &first, 1) != 0) {
    return -1;
  }
  size_t len = 0;
  size_t multiplier = 1;
  for (;;) {
    uint8_t byte;
    if (read_exact(fd, &byte, 1) != 0) {
      return -1;
    }
    len += (size_t)(byte & 0x7f) * multiplier;
    if ((byte & 0x80) == 0) {
      break;
    }
    multiplier *= 128;
    if (multiplier > 128 * 128 * 128) {
      return -1;
    }
  }
  if (len > cap) {
    return -1;
  }
  if (len > 0 && read_exact(fd, body, len) != 0) {
    return -1;
  }
  *header = first;
  *body_len = len;
  return 0;
}

static int connect_mqtt(uint16_t port, const char *client_id) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }
  struct timeval timeout = {.tv_sec = 3, .tv_usec = 0};
  setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
    close(fd);
    return -1;
  }

  uint8_t body[128];
  size_t n = 0;
  n = append_string(body, n, "MQTT");
  body[n++] = 4;    /* MQTT 3.1.1 */
  body[n++] = 0x02; /* clean session */
  body[n++] = 0;    /* keepalive high */
  body[n++] = 60;   /* keepalive low */
  n = append_string(body, n, client_id);
  if (send_packet(fd, 0x10, body, n) != 0) {
    close(fd);
    return -1;
  }

  uint8_t header;
  size_t len = 0;
  if (read_packet(fd, &header, body, sizeof(body), &len) != 0 || header >> 4 != 2 ||
      len < 2 || body[1] != 0) {
    close(fd);
    return -1;
  }
  return fd;
}

static int subscribe_qos1(int fd, const char *topic) {
  uint8_t body[256];
  size_t n = 0;
  body[n++] = 0; /* packet id high */
  body[n++] = 1; /* packet id low */
  n = append_string(body, n, topic);
  body[n++] = 1; /* QoS 1 */
  if (send_packet(fd, 0x82, body, n) != 0) {
    return -1;
  }
  uint8_t header;
  size_t len = 0;
  if (read_packet(fd, &header, body, sizeof(body), &len) != 0 || header >> 4 != 9 ||
      len < 3 || body[2] == 0x80) {
    return -1;
  }
  return 0;
}

static int publish_qos1(int fd, const char *topic, const char *payload) {
  uint8_t body[512];
  size_t n = 0;
  n = append_string(body, n, topic);
  body[n++] = 0; /* packet id high */
  body[n++] = 2; /* packet id low */
  size_t payload_len = strlen(payload);
  memcpy(body + n, payload, payload_len);
  n += payload_len;
  if (send_packet(fd, 0x32, body, n) != 0) {
    return -1;
  }
  uint8_t header;
  size_t len = 0;
  if (read_packet(fd, &header, body, sizeof(body), &len) != 0 || header >> 4 != 4 ||
      len < 2) {
    return -1;
  }
  return 0;
}

static int receive_publish(int fd, const char *expect_topic,
                           const char *expect_payload) {
  uint8_t body[1024];
  uint8_t header;
  size_t len = 0;
  for (;;) {
    if (read_packet(fd, &header, body, sizeof(body), &len) != 0) {
      return -1;
    }
    if (header >> 4 == 3) {
      break;
    }
  }
  if (len < 2) {
    return -1;
  }
  size_t topic_len = (size_t)((body[0] << 8) | body[1]);
  if (len < 2 + topic_len) {
    return -1;
  }
  char topic[256];
  if (topic_len >= sizeof(topic)) {
    return -1;
  }
  memcpy(topic, body + 2, topic_len);
  topic[topic_len] = '\0';
  size_t offset = 2 + topic_len;
  int qos = (header >> 1) & 0x03;
  if (qos > 0) {
    if (len < offset + 2) {
      return -1;
    }
    uint8_t ack[2] = {body[offset], body[offset + 1]};
    if (qos == 1 && send_packet(fd, 0x40, ack, 2) != 0) {
      return -1;
    }
    offset += 2;
  }
  char payload[1024];
  size_t payload_len = len - offset;
  if (payload_len >= sizeof(payload)) {
    return -1;
  }
  memcpy(payload, body + offset, payload_len);
  payload[payload_len] = '\0';
  if (strcmp(topic, expect_topic) != 0 ||
      strcmp(payload, expect_payload) != 0) {
    fprintf(stderr, "unexpected delivery: topic=%s payload=%s\n", topic,
            payload);
    return -1;
  }
  return qos == 1 ? 0 : -1;
}

int main(void) {
  char *error = NULL;
  SerengetiBroker *broker = serengeti_broker_start("{\"port\":0}", &error);
  if (broker == NULL) {
    fprintf(stderr, "start failed: %s\n", error ? error : "unknown");
    serengeti_string_free(error);
    return 1;
  }
  uint16_t port = serengeti_broker_port(broker);
  int sub = -1;
  int pub = -1;
  int rc = 1;
  if (port == 0) {
    fprintf(stderr, "broker did not report a bound port\n");
    goto done;
  }
  sub = connect_mqtt(port, "c-sdk-sub");
  pub = connect_mqtt(port, "c-sdk-pub");
  if (sub < 0 || pub < 0) {
    fprintf(stderr, "MQTT connect failed\n");
    goto done;
  }
  if (subscribe_qos1(sub, "sdk/c") != 0) {
    fprintf(stderr, "MQTT subscribe failed\n");
    goto done;
  }
  if (publish_qos1(pub, "sdk/c", "hello from C") != 0) {
    fprintf(stderr, "MQTT publish failed\n");
    goto done;
  }
  if (receive_publish(sub, "sdk/c", "hello from C") != 0) {
    fprintf(stderr, "MQTT delivery failed\n");
    goto done;
  }
  printf("C SDK pub/sub test passed (port %u)\n", port);
  rc = 0;

done:
  if (sub >= 0) {
    close(sub);
  }
  if (pub >= 0) {
    close(pub);
  }
  if (serengeti_broker_stop(broker) != 0) {
    fprintf(stderr, "stop failed: %s\n", serengeti_broker_last_error(broker));
    rc = 1;
  }
  serengeti_broker_free(broker);
  return rc;
}
