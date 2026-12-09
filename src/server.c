#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include "proto.h"

#define TEAM 12

#define MAX_JOBS 4096
#define CMD_MAX  1024

enum state { QUEUED, RUNNING, DONE, KILLED_TIMEOUT, KILLED_SIGNAL, CANCELLED };

struct job {
    char cmd[CMD_MAX];
    int timeout;
    int prio;
    enum state st;
    int code;
};

static struct job jobs[MAX_JOBS + 1];
static int njobs = 0;
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;

static void status_text(int n, char *out, size_t size)
{
    struct job *j = &jobs[n];

    switch (j->st) {
    case QUEUED:         snprintf(out, size, "T%d-%d QUEUED", TEAM, n); break;
    case RUNNING:        snprintf(out, size, "T%d-%d RUNNING", TEAM, n); break;
    case DONE:           snprintf(out, size, "T%d-%d DONE %d", TEAM, n, j->code); break;
    case KILLED_TIMEOUT: snprintf(out, size, "T%d-%d KILLED TIMEOUT", TEAM, n); break;
    case KILLED_SIGNAL:  snprintf(out, size, "T%d-%d KILLED SIGNAL %d", TEAM, n, j->code); break;
    case CANCELLED:      snprintf(out, size, "T%d-%d CANCELLED", TEAM, n); break;
    }
}

static void set_state(int n, enum state st, int code)
{
    char text[64];

    jobs[n].st = st;
    jobs[n].code = code;
    status_text(n, text, sizeof text);
    printf("server: %s\n", text);
    fflush(stdout);
}

static int parse_id(const char *s)
{
    int team, n;
    char extra;

    if (sscanf(s, "T%d-%d%c", &team, &n, &extra) != 2)
        return -1;
    if (team != TEAM || n < 1 || n > njobs)
        return -1;
    return n;
}

static void *handle_client(void *arg)
{
    int cfd = (int)(intptr_t)arg;
    char line[2048], reply[2200], text[64], id[64];
    int timeout, prio, off = 0, n;

    if (read_line(cfd, line, sizeof line) != 1) {
        close(cfd);
        return NULL;
    }

    pthread_mutex_lock(&mu);
    if (sscanf(line, "SUBMIT %d %d %n", &timeout, &prio, &off) == 2 && off > 0) {
        const char *cmd = line + off;
        if (timeout < 1 || prio < 0 || prio > 9 || cmd[0] == '\0' ||
            strlen(cmd) >= CMD_MAX || njobs >= MAX_JOBS) {
            snprintf(reply, sizeof reply, "ERR bad submit\n");
        } else {
            n = ++njobs;
            strcpy(jobs[n].cmd, cmd);
            jobs[n].timeout = timeout;
            jobs[n].prio = prio;
            set_state(n, QUEUED, 0);
            snprintf(reply, sizeof reply, "OK T%d-%d\n", TEAM, n);
        }
    } else if (sscanf(line, "STATUS %63s", id) == 1) {
        n = parse_id(id);
        if (n < 0) {
            snprintf(reply, sizeof reply, "UNKNOWN %s UNKNOWN\n", id);
        } else {
            status_text(n, text, sizeof text);
            snprintf(reply, sizeof reply, "OK %s\n", text);
        }
    } else {
        snprintf(reply, sizeof reply, "ERR unknown request\n");
    }
    pthread_mutex_unlock(&mu);

    write_all(cfd, reply, strlen(reply));
    close(cfd);
    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }
    int port = atoi(argv[1]);

    signal(SIGPIPE, SIG_IGN);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (bind(lfd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        perror("bind");
        return 1;
    }
    listen(lfd, 16);
    printf("server: listening on port %d\n", port);
    fflush(stdout);

    for (;;) {
        int cfd = accept(lfd, NULL, NULL);
        if (cfd < 0)
            continue;
        printf("server: client connected\n");
        fflush(stdout);

        pthread_t t;
        if (pthread_create(&t, NULL, handle_client, (void *)(intptr_t)cfd) != 0) {
            close(cfd);
            continue;
        }
        pthread_detach(t);
    }
}
