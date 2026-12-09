#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "proto.h"

static int usage(const char *prog)
{
    fprintf(stderr, "usage: %s <host> <port> submit \"<command>\" <timeout> [priority]\n", prog);
    fprintf(stderr, "       %s <host> <port> status|cancel|fetch <id>\n", prog);
    return 1;
}

int main(int argc, char *argv[])
{
    char msg[2048], line[2048];

    if (argc < 5)
        return usage(argv[0]);

    const char *verb = argv[3];
    if (strcmp(verb, "submit") == 0 && (argc == 6 || argc == 7)) {
        if (strchr(argv[4], '\n') != NULL) {
            fprintf(stderr, "client: command must be one line\n");
            return 1;
        }
        snprintf(msg, sizeof msg, "SUBMIT %s %s %s\n",
                 argv[5], argc == 7 ? argv[6] : "0", argv[4]);
    } else if (strcmp(verb, "status") == 0 && argc == 5) {
        snprintf(msg, sizeof msg, "STATUS %s\n", argv[4]);
    } else {
        return usage(argv[0]);
    }

    int fd = connect_to(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }

    write_all(fd, msg, strlen(msg));
    int got = read_line(fd, line, sizeof line);
    close(fd);
    if (got != 1) {
        fprintf(stderr, "client: no answer from server\n");
        return 1;
    }

    const char *sp = strchr(line, ' ');
    const char *text = sp ? sp + 1 : "";

    if (strncmp(line, "OK ", 3) == 0) {
        printf("%s\n", text);
        return 0;
    }
    if (strncmp(line, "FAIL ", 5) == 0) {
        printf("%s\n", text);
        return 1;
    }
    if (strncmp(line, "UNKNOWN ", 8) == 0) {
        printf("%s\n", text);
        return 2;
    }
    fprintf(stderr, "client: %s\n", line);
    return 1;
}
