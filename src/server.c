#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <fcntl.h>
#include <sys/stat.h>
#include "proto.h"

#define TEAM 13

#define MAX_JOBS 4096
#define CMD_MAX  1024
#define MAX_WORKERS 64

enum state { QUEUED, RUNNING, DONE, KILLED_TIMEOUT, KILLED_SIGNAL, CANCELLED };

struct job {
    char cmd[CMD_MAX];
    int timeout;
    int prio;
    enum state st;
    int code;
    int worker;
};

struct worker {
    int used;
    int fd;
    int k;
    int busy;
};

static struct job jobs[MAX_JOBS + 1];
static int njobs = 0;
static struct worker workers[MAX_WORKERS];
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

static int pick_next(void)
{
    for (int n = 1; n <= njobs; n++)
        if (jobs[n].st == QUEUED)
            return n;
    return -1;
}

static void dispatch(void)
{
    char msg[CMD_MAX + 128];

    for (int w = 0; w < MAX_WORKERS; w++) {
        while (workers[w].used && workers[w].busy < workers[w].k) {
            int n = pick_next();
            if (n < 0)
                return;
            int len = snprintf(msg, sizeof msg, "JOB T%d-%d %d %s\n",
                               TEAM, n, jobs[n].timeout, jobs[n].cmd);
            if (write_all(workers[w].fd, msg, len) < 0)
                break;
            jobs[n].worker = w;
            workers[w].busy++;
            set_state(n, RUNNING, 0);
        }
    }
}

static void save_output(int n, const char *out, size_t len)
{
    char path[64];

    snprintf(path, sizeof path, "out/T%d-%d", TEAM, n);
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0)
        return;
    write_all(fd, out, len);
    close(fd);
}

static void send_output(int cfd, int n)
{
    char path[64], head[64];
    char *data = NULL;
    size_t len = 0;
    struct stat st;

    snprintf(path, sizeof path, "out/T%d-%d", TEAM, n);
    int fd = open(path, O_RDONLY);
    if (fd >= 0) {
        if (fstat(fd, &st) == 0 && st.st_size > 0) {
            data = malloc(st.st_size);
            if (data != NULL && read_exact(fd, data, st.st_size) == 1)
                len = st.st_size;
        }
        close(fd);
    }

    int hl = snprintf(head, sizeof head, "DATA %zu\n", len);
    write_all(cfd, head, hl);
    if (len > 0)
        write_all(cfd, data, len);
    free(data);
}

static void serve_worker(int fd, int k)
{
    int w;
    char line[256], id[64], how[16];
    int code, n;
    size_t len;

    pthread_mutex_lock(&mu);
    for (w = 0; w < MAX_WORKERS; w++)
        if (!workers[w].used)
            break;
    if (w == MAX_WORKERS || k < 1) {
        pthread_mutex_unlock(&mu);
        close(fd);
        return;
    }
    workers[w].used = 1;
    workers[w].fd = fd;
    workers[w].k = k;
    workers[w].busy = 0;
    printf("server: worker %d connected, K=%d\n", w, k);
    fflush(stdout);
    dispatch();
    pthread_mutex_unlock(&mu);

    while (read_line(fd, line, sizeof line) == 1) {
        if (sscanf(line, "REPORT %63s %15s %d %zu", id, how, &code, &len) != 4)
            continue;
        char *out = malloc(len + 1);
        if (out == NULL || (len > 0 && read_exact(fd, out, len) != 1)) {
            free(out);
            break;
        }

        pthread_mutex_lock(&mu);
        n = parse_id(id);
        pthread_mutex_unlock(&mu);
        if (n > 0)
            save_output(n, out, len);
        free(out);
        if (n < 0)
            continue;

        pthread_mutex_lock(&mu);
        if (jobs[n].worker == w) {
            jobs[n].worker = -1;
            workers[w].busy--;
            if (jobs[n].st == RUNNING) {
                if (strcmp(how, "EXIT") == 0)
                    set_state(n, DONE, code);
                else if (strcmp(how, "TIMEOUT") == 0)
                    set_state(n, KILLED_TIMEOUT, 0);
                else if (strcmp(how, "CANCELLED") == 0)
                    set_state(n, CANCELLED, 0);
                else
                    set_state(n, KILLED_SIGNAL, code);
            }
            dispatch();
        }
        pthread_mutex_unlock(&mu);
    }

    pthread_mutex_lock(&mu);
    workers[w].used = 0;
    for (n = 1; n <= njobs; n++) {
        if (jobs[n].worker == w) {
            jobs[n].worker = -1;
            if (jobs[n].st == RUNNING)
                set_state(n, QUEUED, 0);
        }
    }
    printf("server: worker %d left\n", w);
    fflush(stdout);
    dispatch();
    pthread_mutex_unlock(&mu);
    close(fd);
}

static void *handle_client(void *arg)
{
    int cfd = (int)(intptr_t)arg;
    char line[2048], reply[2200], text[64], id[64];
    int timeout, prio, off = 0, n, fetch_n = 0;

    if (read_line(cfd, line, sizeof line) != 1) {
        close(cfd);
        return NULL;
    }

    if (sscanf(line, "HELLO %d", &n) == 1) {
        serve_worker(cfd, n);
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
            jobs[n].worker = -1;
            set_state(n, QUEUED, 0);
            snprintf(reply, sizeof reply, "OK T%d-%d\n", TEAM, n);
            dispatch();
        }
    } else if (sscanf(line, "STATUS %63s", id) == 1) {
        n = parse_id(id);
        if (n < 0) {
            snprintf(reply, sizeof reply, "UNKNOWN %s UNKNOWN\n", id);
        } else {
            status_text(n, text, sizeof text);
            snprintf(reply, sizeof reply, "OK %s\n", text);
        }
    } else if (sscanf(line, "CANCEL %63s", id) == 1) {
        n = parse_id(id);
        if (n < 0) {
            snprintf(reply, sizeof reply, "UNKNOWN %s UNKNOWN\n", id);
        } else if (jobs[n].st == QUEUED || jobs[n].st == RUNNING) {
            if (jobs[n].st == RUNNING && jobs[n].worker >= 0) {
                char msg[96];
                int len = snprintf(msg, sizeof msg, "CANCEL T%d-%d\n", TEAM, n);
                write_all(workers[jobs[n].worker].fd, msg, len);
            }
            set_state(n, CANCELLED, 0);
            snprintf(reply, sizeof reply, "OK T%d-%d CANCELLED\n", TEAM, n);
        } else {
            snprintf(reply, sizeof reply, "FAIL T%d-%d ALREADY FINISHED\n", TEAM, n);
        }
    } else if (sscanf(line, "FETCH %63s", id) == 1) {
        n = parse_id(id);
        if (n < 0) {
            snprintf(reply, sizeof reply, "UNKNOWN %s UNKNOWN\n", id);
        } else if (jobs[n].st == QUEUED || jobs[n].st == RUNNING) {
            snprintf(reply, sizeof reply, "FAIL T%d-%d NOT FINISHED\n", TEAM, n);
        } else {
            fetch_n = n;
        }
    } else {
        snprintf(reply, sizeof reply, "ERR unknown request\n");
    }
    pthread_mutex_unlock(&mu);

    if (fetch_n > 0)
        send_output(cfd, fetch_n);
    else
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
    mkdir("out", 0755);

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
