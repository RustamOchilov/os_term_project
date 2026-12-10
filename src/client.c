#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "proto.h"

static int usage(const char *prog)
{
    fprintf(stderr, "usage: %s <host> <port> submit \"<command>\" <timeout> [priority]\n", prog);
    fprintf(stderr, "       %s <host> <port> status|cancel|fetch <id>\n", prog);
    return 1;
}

static int print_data(int fd, const char *line)
{
    size_t len;

    if (sscanf(line, "DATA %zu", &len) != 1)
        return 1;
    char *buf = malloc(len + 1);
    if (buf == NULL || (len > 0 && read_exact(fd, buf, len) != 1)) {
        fprintf(stderr, "client: output cut short\n");
        free(buf);
        return 1;
    }
    fwrite(buf, 1, len, stdout);
    free(buf);
    return 0;
}

int main(int argc, char *argv[])
{
    char msg[2048], line[2048];

    if (argc < 5)
        return usage(argv[0]);

    const char *verb = argv[3];
    int is_fetch = 0;

    if (strcmp(verb, "submit") == 0 && (argc == 6 || argc == 7)) {
        if (strchr(argv[4], '\n') != NULL) {
            fprintf(stderr, "client: command must be one line\n");
            return 1;
        }
        snprintf(msg, sizeof msg, "SUBMIT %s %s %s\n",
                 argv[5], argc == 7 ? argv[6] : "0", argv[4]);
    } else if (strcmp(verb, "status") == 0 && argc == 5) {
        snprintf(msg, sizeof msg, "STATUS %s\n", argv[4]);
    } else if (strcmp(verb, "cancel") == 0 && argc == 5) {
        snprintf(msg, sizeof msg, "CANCEL %s\n", argv[4]);
    } else if (strcmp(verb, "fetch") == 0 && argc == 5) {
        snprintf(msg, sizeof msg, "FETCH %s\n", argv[4]);
        is_fetch = 1;
    } else {
        return usage(argv[0]);
    }

    int fd = connect_to(argv[1], argv[2]);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 3;
    }

    write_all(fd, msg, strlen(msg));
    if (read_line(fd, line, sizeof line) != 1) {
        fprintf(stderr, "client: no answer from server\n");
        close(fd);
        return 1;
    }

    const char *sp = strchr(line, ' ');
    const char *text = sp ? sp + 1 : "";
    int rc;

    if (strncmp(line, "DATA ", 5) == 0) {
        rc = print_data(fd, line);
    } else if (strncmp(line, "OK ", 3) == 0) {
        printf("%s\n", text);
        rc = 0;
    } else if (strncmp(line, "FAIL ", 5) == 0) {
        if (is_fetch)
            fprintf(stderr, "%s\n", text);
        else
            printf("%s\n", text);
        rc = 1;
    } else if (strncmp(line, "UNKNOWN ", 8) == 0) {
        printf("%s\n", text);
        rc = 2;
    } else {
        fprintf(stderr, "client: %s\n", line);
        rc = 1;
    }
    close(fd);
    return rc;
}
