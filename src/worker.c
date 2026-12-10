#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "proto.h"

#define MAX_SLOTS 64
#define CMD_MAX   1024

enum reason { NONE, BY_TIMEOUT, BY_CANCEL, BY_SHUTDOWN };

struct slot {
    int used;
    char id[64];
    pid_t pid;
    enum reason why;
};

struct task {
    char id[64];
    int timeout;
    char cmd[CMD_MAX];
};

static struct slot slots[MAX_SLOTS];
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t send_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t fork_mu = PTHREAD_MUTEX_INITIALIZER;
static int sfd = -1;
static int active = 0;
static int shutting_down = 0;

static long now_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

static int add_slot(const char *id, pid_t pid)
{
    int i;

    pthread_mutex_lock(&mu);
    for (i = 0; i < MAX_SLOTS; i++) {
        if (!slots[i].used) {
            slots[i].used = 1;
            snprintf(slots[i].id, sizeof slots[i].id, "%s", id);
            slots[i].pid = pid;
            slots[i].why = NONE;
            break;
        }
    }
    pthread_mutex_unlock(&mu);
    return i < MAX_SLOTS ? i : -1;
}

static void kill_slot(int i, enum reason why)
{
    if (slots[i].why == NONE)
        slots[i].why = why;
    kill(-slots[i].pid, SIGKILL);
}

static void send_report(const char *id, const char *how, int code,
                        const char *out, size_t len)
{
    char head[256];
    int hl = snprintf(head, sizeof head, "REPORT %s %s %d %zu\n", id, how, code, len);

    pthread_mutex_lock(&send_mu);
    write_all(sfd, head, hl);
    if (len > 0)
        write_all(sfd, out, len);
    pthread_mutex_unlock(&send_mu);
}

static void *run_job(void *arg)
{
    struct task *t = arg;
    int p[2];
    pid_t pid;

    pthread_mutex_lock(&fork_mu);
    if (pipe(p) < 0) {
        pthread_mutex_unlock(&fork_mu);
        send_report(t->id, "SIGNAL", 0, NULL, 0);
        free(t);
        return NULL;
    }
    fcntl(p[0], F_SETFD, FD_CLOEXEC);
    fcntl(p[1], F_SETFD, FD_CLOEXEC);
    pid = fork();
    if (pid == 0) {
        sigset_t all;
        sigfillset(&all);
        sigprocmask(SIG_UNBLOCK, &all, NULL);
        signal(SIGPIPE, SIG_DFL);
        setpgid(0, 0);
        dup2(p[1], STDOUT_FILENO);
        dup2(p[1], STDERR_FILENO);
        execl("/bin/sh", "sh", "-c", t->cmd, (char *)NULL);
        _exit(127);
    }
    pthread_mutex_unlock(&fork_mu);
    close(p[1]);
    if (pid < 0) {
        close(p[0]);
        send_report(t->id, "SIGNAL", 0, NULL, 0);
        free(t);
        return NULL;
    }
    setpgid(pid, pid);

    int s = add_slot(t->id, pid);
    pthread_mutex_lock(&mu);
    if (shutting_down && s >= 0)
        kill_slot(s, BY_SHUTDOWN);
    pthread_mutex_unlock(&mu);
    printf("worker: started %s (pid %d): %s\n", t->id, (int)pid, t->cmd);
    fflush(stdout);

    char *out = NULL;
    size_t len = 0, cap = 0;
    long deadline = now_ms() + t->timeout * 1000L;
    int killed = 0;

    for (;;) {
        int wait_ms = -1;

        if (!killed) {
            long left = deadline - now_ms();
            if (left <= 0) {
                pthread_mutex_lock(&mu);
                if (s >= 0)
                    kill_slot(s, BY_TIMEOUT);
                else
                    kill(-pid, SIGKILL);
                pthread_mutex_unlock(&mu);
                killed = 1;
                continue;
            }
            wait_ms = (int)left;
        }

        struct pollfd pf = { p[0], POLLIN, 0 };
        int r = poll(&pf, 1, wait_ms);
        if (r < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (r == 0)
            continue;

        char buf[4096];
        ssize_t n = read(p[0], buf, sizeof buf);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (n == 0)
            break;
        if (len + n > cap) {
            cap = (len + n) * 2;
            out = realloc(out, cap);
        }
        memcpy(out + len, buf, n);
        len += n;
    }
    close(p[0]);

    int status;
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR)
        ;

    enum reason why = killed ? BY_TIMEOUT : NONE;
    pthread_mutex_lock(&mu);
    if (s >= 0) {
        why = slots[s].why;
        slots[s].used = 0;
    }
    pthread_mutex_unlock(&mu);

    const char *how;
    int code;
    if (WIFEXITED(status) && why == NONE) {
        how = "EXIT";
        code = WEXITSTATUS(status);
    } else if (why == BY_TIMEOUT) {
        how = "TIMEOUT";
        code = 0;
    } else if (why == BY_CANCEL) {
        how = "CANCELLED";
        code = 0;
    } else if (why == BY_SHUTDOWN) {
        how = "SIGNAL";
        code = SIGKILL;
    } else if (WIFSIGNALED(status)) {
        how = "SIGNAL";
        code = WTERMSIG(status);
    } else {
        how = "EXIT";
        code = WIFEXITED(status) ? WEXITSTATUS(status) : 0;
    }

    send_report(t->id, how, code, out, len);
    printf("worker: finished %s: %s %d\n", t->id, how, code);
    fflush(stdout);

    free(out);
    free(t);
    pthread_mutex_lock(&mu);
    active--;
    pthread_mutex_unlock(&mu);
    return NULL;
}

static void shutdown_worker(const char *why)
{
    pthread_mutex_lock(&mu);
    if (shutting_down) {
        pthread_mutex_unlock(&mu);
        for (;;)
            pause();
    }
    shutting_down = 1;
    printf("worker: %s, killing %d running job(s)\n", why, active);
    fflush(stdout);
    for (int i = 0; i < MAX_SLOTS; i++)
        if (slots[i].used)
            kill_slot(i, BY_SHUTDOWN);
    pthread_mutex_unlock(&mu);

    long end = now_ms() + 1500;
    for (;;) {
        pthread_mutex_lock(&mu);
        int left = active;
        pthread_mutex_unlock(&mu);
        if (left == 0 || now_ms() > end)
            break;
        usleep(10000);
    }
    printf("worker: exiting\n");
    fflush(stdout);
    exit(0);
}

static void *signal_thread(void *arg)
{
    sigset_t *set = arg;
    int sig;

    sigwait(set, &sig);
    shutdown_worker("SIGTERM received");
    return NULL;
}

static void cancel_job(const char *id)
{
    pthread_mutex_lock(&mu);
    for (int i = 0; i < MAX_SLOTS; i++)
        if (slots[i].used && strcmp(slots[i].id, id) == 0)
            kill_slot(i, BY_CANCEL);
    pthread_mutex_unlock(&mu);
}

int main(int argc, char *argv[])
{
    if (argc != 3 && argc != 4) {
        fprintf(stderr, "usage: %s <server-host> <server-port> [K]\n", argv[0]);
        return 1;
    }
    int k = (argc == 4) ? atoi(argv[3]) : 1;
    if (k < 1 || k > MAX_SLOTS) {
        fprintf(stderr, "worker: K must be 1..%d\n", MAX_SLOTS);
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);

    static sigset_t set;
    sigemptyset(&set);
    sigaddset(&set, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &set, NULL);
    pthread_t sig_th;
    pthread_create(&sig_th, NULL, signal_thread, &set);
    pthread_detach(sig_th);

    sfd = connect_to(argv[1], argv[2]);
    if (sfd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%s\n", argv[1], argv[2]);
        return 1;
    }
    fcntl(sfd, F_SETFD, FD_CLOEXEC);

    char line[2048];
    int hl = snprintf(line, sizeof line, "HELLO %d\n", k);
    pthread_mutex_lock(&send_mu);
    write_all(sfd, line, hl);
    pthread_mutex_unlock(&send_mu);

    printf("worker: connected to %s:%s, K=%d\n", argv[1], argv[2], k);
    fflush(stdout);

    while (read_line(sfd, line, sizeof line) == 1) {
        char id[64];
        int timeout, off = 0;

        if (sscanf(line, "JOB %63s %d %n", id, &timeout, &off) == 2 && off > 0) {
            pthread_mutex_lock(&mu);
            if (shutting_down) {
                pthread_mutex_unlock(&mu);
                continue;
            }
            active++;
            pthread_mutex_unlock(&mu);

            struct task *t = malloc(sizeof *t);
            snprintf(t->id, sizeof t->id, "%s", id);
            t->timeout = timeout;
            snprintf(t->cmd, sizeof t->cmd, "%s", line + off);

            pthread_t th;
            if (pthread_create(&th, NULL, run_job, t) != 0) {
                send_report(id, "SIGNAL", 0, NULL, 0);
                free(t);
                pthread_mutex_lock(&mu);
                active--;
                pthread_mutex_unlock(&mu);
                continue;
            }
            pthread_detach(th);
        } else if (sscanf(line, "CANCEL %63s", id) == 1) {
            cancel_job(id);
        }
    }

    shutdown_worker("server closed the connection");
    return 0;
}
