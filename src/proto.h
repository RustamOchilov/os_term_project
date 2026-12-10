#ifndef PROTO_H
#define PROTO_H

#include <stddef.h>

int read_line(int fd, char *buf, int size);
int write_all(int fd, const char *buf, size_t len);
int connect_to(const char *host, const char *port);
int read_exact(int fd, char *buf, size_t len);
void no_delay(int fd);

#endif
