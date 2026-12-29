/* Linked only into the test program. Allow one DNS name, no external traffic. */
#include <arpa/inet.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifdef HISTORY_PEER
#define EXPECTED_HOST "data.alpaca.markets"
#else
#define EXPECTED_HOST "stream.data.alpaca.markets"
#endif

extern int __real_getaddrinfo(const char *, const char *, const struct addrinfo *, struct addrinfo **);
extern int __real_socket(int, int, int);
extern int __real_connect(int, const struct sockaddr *, socklen_t);

int __wrap_getaddrinfo(const char *host, const char *service, const struct addrinfo *hints,
                       struct addrinfo **result) {
    const char *port = getenv("PEER_PORT");
    fputs("resolve\n", stderr);
    if (!port || !host || strcmp(host, EXPECTED_HOST) ||
        !service || strcmp(service, "443")) exit(1);
    struct addrinfo local = *hints;
    local.ai_flags = AI_NUMERICHOST | AI_NUMERICSERV;
    return __real_getaddrinfo("127.0.0.1", port, &local, result);
}

int __wrap_socket(int family, int type, int protocol) {
    fputs("socket\n", stderr);
    if (!getenv("PEER_PORT")) exit(1);
    return __real_socket(family, type, protocol);
}

int __wrap_connect(int fd, const struct sockaddr *addr, socklen_t len) {
    const struct sockaddr_in *peer = (const struct sockaddr_in *)addr;
    const char *port = getenv("PEER_PORT");
    fputs("connect\n", stderr);
    if (!port || addr->sa_family != AF_INET || ntohl(peer->sin_addr.s_addr) != INADDR_LOOPBACK ||
        ntohs(peer->sin_port) != atoi(port)) exit(1);
    return __real_connect(fd, addr, len);
}
