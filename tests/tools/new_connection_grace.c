#include <arpa/inet.h>
#include <errno.h>
#include <inttypes.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <openssl/err.h>
#include <openssl/ssl.h>

#include <cdb2api.h>

/* Must stay well under new_connection_grace_ms (100ms) so that a per-read
 * timer never fires, while the total time spent dribbling is far above it. */
#define GRACE_MS 100
#define DRIBBLE_INTERVAL_MS 20
#define DRIBBLE_TOTAL_MS 10000
#define GOOD_CLIENT_DEADLINE_MS 2000

#define REQ_CDB2QUERY 1
#define REQ_RESET 108
#define REQ_SSLCONN 121

enum { SLOW_EVICTED = 0, SLOW_NOT_EVICTED = 1, SLOW_EVICTED_EARLY = 2, SLOW_SETUP_FAILED = 3 };

enum stage { HDR, PAYLOAD, RESET, SSL_HANDSHAKE, SSL_HDR, SSL_PAYLOAD };

static const char *stage_str[] = {"hdr", "payload", "reset", "ssl_handshake", "ssl_hdr", "ssl_payload"};

struct newsqlheader {
    uint32_t type, compression, state, length;
};

static const char *host;
static int port;
static int64_t start;

static int64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void sleep_ms(int ms)
{
    struct timespec ts = {.tv_sec = ms / 1000, .tv_nsec = (ms % 1000) * 1000000L};
    while (nanosleep(&ts, &ts) == -1 && errno == EINTR)
        ;
}

static int connect_to(void)
{
    struct addrinfo hints = {.ai_family = AF_INET, .ai_socktype = SOCK_STREAM}, *res;
    char portstr[16];
    snprintf(portstr, sizeof(portstr), "%d", port);
    if (getaddrinfo(host, portstr, &hints, &res) != 0) {
        fprintf(stderr, "getaddrinfo %s:%d failed\n", host, port);
        return -1;
    }
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1 || connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
        fprintf(stderr, "connect %s:%d failed: %s\n", host, port, strerror(errno));
        freeaddrinfo(res);
        return -1;
    }
    freeaddrinfo(res);
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    return fd;
}

static struct newsqlheader mkhdr(int type, int length)
{
    struct newsqlheader h = {.type = htonl(type), .length = htonl(length)};
    return h;
}

/* Peek so that TLS records (eg session tickets) are left for nobody to misparse; EOF/RST still shows. */
static int server_closed(int fd)
{
    char c;
    ssize_t n = recv(fd, &c, 1, MSG_DONTWAIT | MSG_PEEK);
    if (n == 0) return 1;
    if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) return 1;
    return 0;
}

__attribute__((noreturn)) static void slow_exit(int fd, size_t sent, int closed)
{
    int64_t elapsed = now_ms() - start;
    if (!closed) {
        fprintf(stderr, "slow client: still connected after %" PRId64 "ms, %zu bytes dribbled\n", elapsed, sent);
        _exit(SLOW_NOT_EVICTED);
    }
    fprintf(stderr, "slow client: dropped by server after %" PRId64 "ms, %zu bytes dribbled\n", elapsed, sent);
    _exit(elapsed < GRACE_MS ? SLOW_EVICTED_EARLY : SLOW_EVICTED);
}

/* Sends buf one byte per interval (then nothing) until the server drops us or time runs out. */
__attribute__((noreturn)) static void dribble(int fd, SSL *ssl, const void *buf, size_t len)
{
    const char *p = buf;
    size_t sent = 0;
    while (now_ms() - start < DRIBBLE_TOTAL_MS) {
        if (server_closed(fd)) slow_exit(fd, sent, 1);
        if (sent < len) {
            int rc = ssl ? SSL_write(ssl, p + sent, 1) : send(fd, p + sent, 1, MSG_NOSIGNAL);
            if (rc != 1) slow_exit(fd, sent, 1);
            ++sent;
        }
        sleep_ms(DRIBBLE_INTERVAL_MS);
    }
    slow_exit(fd, sent, 0);
}

static int send_all(int fd, SSL *ssl, const void *buf, size_t len)
{
    if (ssl) return SSL_write(ssl, buf, len) == (int)len ? 0 : -1;
    return send(fd, buf, len, MSG_NOSIGNAL) == (ssize_t)len ? 0 : -1;
}

static SSL_CTX *client_ctx(void)
{
    SSL_CTX *ctx = SSL_CTX_new(TLS_client_method());
    const char *dir = getenv("TESTDIR");
    if (dir) {
        char crt[4096], key[4096];
        snprintf(crt, sizeof(crt), "%s/client.crt", dir);
        snprintf(key, sizeof(key), "%s/client.key", dir);
        SSL_CTX_use_certificate_file(ctx, crt, SSL_FILETYPE_PEM);
        SSL_CTX_use_PrivateKey_file(ctx, key, SSL_FILETYPE_PEM);
    }
    SSL_CTX_set_verify(ctx, SSL_VERIFY_NONE, NULL);
    return ctx;
}

static int request_ssl(int fd)
{
    struct newsqlheader h = mkhdr(REQ_SSLCONN, 0);
    char resp;
    if (send_all(fd, NULL, &h, sizeof(h)) || recv(fd, &resp, 1, 0) != 1) {
        fprintf(stderr, "slow client: sslconn request failed: %s\n", strerror(errno));
        return -1;
    }
    if (resp != 'Y') {
        fprintf(stderr, "slow client: server does not support ssl (resp:%c)\n", resp);
        return -1;
    }
    return 0;
}

__attribute__((noreturn)) static void slow_client(int fd, enum stage stage)
{
    /* Never go quiet once the header starts: a stall, unlike a dribble, also trips a per-read timeout */
    static struct {
        struct newsqlheader hdr;
        char payload[1 << 20];
    } msg;
    msg.hdr = mkhdr(REQ_CDB2QUERY, sizeof(msg.payload));
    SSL *ssl = NULL;

    if (send_all(fd, NULL, "newsql\n", 7)) _exit(SLOW_SETUP_FAILED);

    switch (stage) {
    case HDR:
        dribble(fd, NULL, &msg, sizeof(msg));
    case PAYLOAD:
        if (send_all(fd, NULL, &msg.hdr, sizeof(msg.hdr))) _exit(SLOW_SETUP_FAILED);
        dribble(fd, NULL, msg.payload, sizeof(msg.payload));
    case RESET: {
        struct newsqlheader reset = mkhdr(REQ_RESET, 0);
        if (send_all(fd, NULL, &reset, sizeof(reset))) _exit(SLOW_SETUP_FAILED);
        dribble(fd, NULL, &msg, sizeof(msg));
    }
    case SSL_HANDSHAKE: {
        if (request_ssl(fd)) _exit(SLOW_SETUP_FAILED);
        /* Memory bios so we can get the ClientHello and send it a byte at a time */
        ssl = SSL_new(client_ctx());
        BIO *rbio = BIO_new(BIO_s_mem()), *wbio = BIO_new(BIO_s_mem());
        SSL_set_bio(ssl, rbio, wbio);
        SSL_connect(ssl);
        char *hello;
        long len = BIO_get_mem_data(wbio, &hello);
        if (len <= 0) _exit(SLOW_SETUP_FAILED);
        dribble(fd, NULL, hello, len);
    }
    case SSL_HDR:
    case SSL_PAYLOAD:
        if (request_ssl(fd)) _exit(SLOW_SETUP_FAILED);
        ssl = SSL_new(client_ctx());
        SSL_set_fd(ssl, fd);
        if (SSL_connect(ssl) != 1) {
            fprintf(stderr, "slow client: SSL_connect failed\n");
            ERR_print_errors_fp(stderr);
            _exit(SLOW_SETUP_FAILED);
        }
        if (stage == SSL_HDR) dribble(fd, ssl, &msg, sizeof(msg));
        if (send_all(fd, ssl, &msg.hdr, sizeof(msg.hdr))) _exit(SLOW_SETUP_FAILED);
        dribble(fd, ssl, msg.payload, sizeof(msg.payload));
    default:
        abort();
    }
}

static int good_client(const char *dbname)
{
    cdb2_hndl_tp *h = NULL;
    int rc = cdb2_open(&h, dbname, host, CDB2_DIRECT_CPU);
    if (rc == CDB2_OK) rc = cdb2_run_statement(h, "select 1");
    if (rc == CDB2_OK) rc = cdb2_next_record(h);
    int64_t elapsed = now_ms() - start;
    fprintf(stderr, "good client: rc:%d err:%s at %" PRId64 "ms\n", rc, rc == CDB2_OK ? "" : cdb2_errstr(h), elapsed);
    cdb2_close(h);
    if (rc != CDB2_OK) return -1;
    if (elapsed > GOOD_CLIENT_DEADLINE_MS) {
        fprintf(stderr, "good client: took longer than %dms\n", GOOD_CLIENT_DEADLINE_MS);
        return -1;
    }
    return 0;
}

static int run_case(const char *dbname, enum stage stage, int delay_ms)
{
    fprintf(stderr, "\ncase: stage:%s good client arrives at %dms\n", stage_str[stage], delay_ms);
    int fd = connect_to();
    if (fd == -1) return -1;
    start = now_ms();
    pid_t pid = fork();
    if (pid == 0) slow_client(fd, stage);
    close(fd);

    sleep_ms(delay_ms);
    int good = good_client(dbname);

    int status;
    waitpid(pid, &status, 0);
    int slow = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
    if (good != 0 || slow != SLOW_EVICTED) {
        const char *s = slow == SLOW_EVICTED            ? "evicted"
                        : slow == SLOW_NOT_EVICTED      ? "not evicted"
                        : slow == SLOW_EVICTED_EARLY    ? "evicted before grace period"
                        : slow == SLOW_SETUP_FAILED     ? "setup failed"
                                                        : "crashed";
        fprintf(stderr, "FAIL: stage:%s delay:%dms good-client:%s slow-client:%s\n", stage_str[stage], delay_ms,
                good ? "failed" : "ok", s);
        return -1;
    }
    return 0;
}

int main(int argc, char **argv)
{
    if (argc != 4) {
        fprintf(stderr, "usage: %s <dbname> <host> <port>\n", argv[0]);
        return EXIT_FAILURE;
    }
    signal(SIGPIPE, SIG_IGN);
    cdb2_disable_sockpool();
    setenv("COMDB2_CONFIG_MAX_LOCAL_CONNECTION_CACHE_ENTRIES", "0", 1);
    char *conf = getenv("CDB2_CONFIG");
    if (conf) cdb2_set_comdb2db_config(conf);

    const char *dbname = argv[1];
    host = argv[2];
    port = atoi(argv[3]);

    struct {
        enum stage stage;
        int delay_ms;
    } cases[] = {
        {HDR, 200}, {PAYLOAD, 200}, {RESET, 200}, {SSL_HANDSHAKE, 200}, {SSL_HDR, 200}, {SSL_PAYLOAD, 200},
        {HDR, 20}, /* good client shows up inside the grace period */
    };
    int fail = 0;
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i) {
        if (run_case(dbname, cases[i].stage, cases[i].delay_ms)) ++fail;
    }
    if (fail) {
        fprintf(stderr, "\n%d case(s) failed\n", fail);
        return EXIT_FAILURE;
    }
    fprintf(stderr, "\nPASS\n");
    return EXIT_SUCCESS;
}
