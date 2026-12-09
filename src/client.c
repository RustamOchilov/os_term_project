#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "proto.h"

int main(int argc, char *argv[])
{
    if (argc < 4) {
        fprintf(stderr, "usage: %s <host> <port> <verb> ...\n", argv[0]);
        return 1;
    }

    int fd = connect_to(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }

    char msg[1024], line[1024];
    snprintf(msg, sizeof msg, "%s\n", argv[3]);
    write_all(fd, msg, strlen(msg));

    if (read_line(fd, line, sizeof line) == 1)
        printf("%s\n", line);

    close(fd);
    return 0;
}
