/*
 * linux_udp_baseline.c —— Linux 回环上 SO_RCVBUF 的行为基准（ChenlongOS 对照用）
 *
 * 结构：main 里按段顺序执行，每段"建套接字 -> 做事 -> 立刻打印 -> 关掉"，
 *      下一段重新建套接字，段与段之间不共享状态。
 *
 *   段0  环境：rmem_max / rmem_default
 *   段1  两个套接字各申请 8 KiB / 128 KiB，读回；再验证互不影响   （验收第 1 行）
 *   段2  同一批 100 条报文，两个接收端都发完后才开始读            （验收第 2 行）
 *   段3  排队载荷超过小档后 128 KiB 缩到 8 KiB                     （验收第 3 行）
 *   段4  请求值撞上限 / 撞下限的读回值                            （读回规则）
 *
 * 编译：gcc -O2 -Wall -Wextra -o linux_udp_baseline linux_udp_baseline.c
 * 运行：./linux_udp_baseline | tee linux_udp_baseline_result.txt
 */

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define KIB(x) ((x) * 1024)
#define PKT_SIZE 1024   /* 每条报文 1 KiB 净荷 */
#define BATCH 100       /* 每批 100 条 = 100 KiB 净荷（超过原先 64 KiB 的行为） */

/* 把 fd 上的报文全部非阻塞读出并打印一行统计；用完恢复原文件状态标志。
 * 序号放在每个报文前 4 字节（大端），其余字节填 (seq & 0xFF) 用于校验内容。 */
static void drain(int fd, const char *tag) {
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);

    char buf[PKT_SIZE];
    int pkts = 0, bytes = 0, ordered = 1, content_ok = 1;
    int first_seq = -1, last_seq = -1;
    ssize_t n;

    while ((n = recvfrom(fd, buf, sizeof(buf), 0, NULL, NULL)) >= 0) {
        uint32_t net_seq;
        memcpy(&net_seq, buf, sizeof(net_seq));
        int seq = (int)ntohl(net_seq);

        if (first_seq < 0) first_seq = seq;
        if (seq <= last_seq) ordered = 0;   /* 丢包允许，但顺序不能乱 */
        last_seq = seq;

        if (n != PKT_SIZE) {
            content_ok = 0;
        } else {
            for (int i = (int)sizeof(net_seq); i < (int)n; i++) {
                if ((unsigned char)buf[i] != (unsigned char)(seq & 0xFF)) {
                    content_ok = 0;
                    break;
                }
            }
        }
        pkts++;
        bytes += (int)n;
    }
    if (errno != EAGAIN && errno != EWOULDBLOCK) { perror("recvfrom"); exit(1); }

    fcntl(fd, F_SETFL, flags);
    printf("  %s: 实收 %3d 包 (%6d B) | 序号 %3d..%3d | 递增 %s | 原内容 %s\n",
           tag, pkts, bytes, first_seq, last_seq,
           ordered ? "YES" : "NO", content_ok ? "YES" : "NO");
}

/* 建一个绑定在 127.0.0.1 随机端口上的 UDP 套接字，回填它的地址 */
static int bind_udp(struct sockaddr_in *addr) {
    int fd = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (fd < 0) { perror("socket"); exit(1); }

    memset(addr, 0, sizeof(*addr));
    addr->sin_family = AF_INET;
    addr->sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr->sin_port = htons(0);
    if (bind(fd, (struct sockaddr *)addr, sizeof(*addr)) < 0) { perror("bind"); exit(1); }

    socklen_t len = sizeof(*addr);
    if (getsockname(fd, (struct sockaddr *)addr, &len) < 0) { perror("getsockname"); exit(1); }
    return fd;
}

/* setsockopt(SO_RCVBUF) 并返回读回值 */
static int set_rcvbuf(int fd, int req) {
    if (setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &req, sizeof(req)) < 0) {
        perror("setsockopt SO_RCVBUF"); exit(1);
    }
    int got = 0;
    socklen_t len = sizeof(got);
    if (getsockopt(fd, SOL_SOCKET, SO_RCVBUF, &got, &len) < 0) {
        perror("getsockopt SO_RCVBUF"); exit(1);
    }
    return got;
}

/* 只读 SO_RCVBUF，不修改 */
static int get_rcvbuf(int fd) {
    int got = 0;
    socklen_t len = sizeof(got);
    if (getsockopt(fd, SOL_SOCKET, SO_RCVBUF, &got, &len) < 0) {
        perror("getsockopt SO_RCVBUF"); exit(1);
    }
    return got;
}

int main(void) {
    struct sockaddr_in a, b, c, cap;
    int fd_a, fd_b, fd_c, fd_cap, sender;
    int sent, got, x;

    /* ===================== 段0：环境 ===================== */
    long rmem_max = -1, rmem_default = -1;
    FILE *f = fopen("/proc/sys/net/core/rmem_max", "r");
    if (f) { if (fscanf(f, "%ld", &rmem_max) != 1) rmem_max = -1; fclose(f); }
    f = fopen("/proc/sys/net/core/rmem_default", "r");
    if (f) { if (fscanf(f, "%ld", &rmem_default) != 1) rmem_default = -1; fclose(f); }

    printf("=== 段0 环境 ===\n");
    printf("  net.core.rmem_max = %ld B | net.core.rmem_default = %ld B\n", rmem_max, rmem_default);
    printf("  每批 %d 条 × %d B 净荷 = %d KiB\n\n", BATCH, PKT_SIZE, BATCH * PKT_SIZE / 1024);

    /* ===================== 段1：两档读回 + 互不影响 ===================== */
    printf("=== 段1 两档读回 + 每套接字独立 ===\n");
    fd_a = bind_udp(&a);   /* 小档 */
    fd_b = bind_udp(&b);   /* 大档 */

    x = set_rcvbuf(fd_a, KIB(8));
    printf("  A 申请 %6d B -> 读回 %6d B (×%.2f)\n", KIB(8), x, (double)x / KIB(8));
    x = set_rcvbuf(fd_b, KIB(128));
    printf("  B 申请 %6d B -> 读回 %6d B (×%.2f)\n", KIB(128), x, (double)x / KIB(128));

    got = get_rcvbuf(fd_a);
    printf("  设完 B 之后复读 A = %d B\n", got);
    x = set_rcvbuf(fd_a, KIB(64));           /* 故意改动 A */
    printf("  改动 A(申请 %5d B) -> 读回 %6d B\n", KIB(64), x);
    got = get_rcvbuf(fd_b);
    printf("  改动 A 之后复读 B = %d B\n", got);
    x = set_rcvbuf(fd_a, KIB(8));            /* 复原 A */
    printf("  复原 A 申请 %5d B -> 读回 %6d B\n", KIB(8), x);

    close(fd_a);
    close(fd_b);
    printf("\n");

    /* ===================== 段2：同批报文，发完再读 ===================== */
    printf("=== 段2 同一批报文，两个接收端都在发送结束后才读 ===\n");
    fd_a = bind_udp(&a);  got = set_rcvbuf(fd_a, KIB(8));
    printf("  A 读回 %d B | ", got);
    fd_b = bind_udp(&b);  got = set_rcvbuf(fd_b, KIB(128));
    printf("B 读回 %d B\n", got);

    sender = bind_udp(&c);   /* 发送端也绑一个本地端口，避免被 ICMP 影响 */

    /* 先全部发给 A（发送超过 A 容量的部分会被内核丢弃），再全部发给 B */
    sent = 0;
    for (int seq = 0; seq < BATCH; seq++) {
        char pkt[PKT_SIZE];
        uint32_t net_seq = htonl((uint32_t)seq);
        memset(pkt, seq & 0xFF, sizeof(pkt));
        memcpy(pkt, &net_seq, sizeof(net_seq));
        if (sendto(sender, pkt, sizeof(pkt), 0, (struct sockaddr *)&a, sizeof(a)) < 0) {
            perror("sendto -> A"); break;
        }
        sent++;
    }
    printf("  发往 A: %d 条\n", sent);
    sent = 0;
    for (int seq = 0; seq < BATCH; seq++) {
        char pkt[PKT_SIZE];
        uint32_t net_seq = htonl((uint32_t)seq);
        memset(pkt, seq & 0xFF, sizeof(pkt));
        memcpy(pkt, &net_seq, sizeof(net_seq));
        if (sendto(sender, pkt, sizeof(pkt), 0, (struct sockaddr *)&b, sizeof(b)) < 0) {
            perror("sendto -> B"); break;
        }
        sent++;
    }
    printf("  发往 B: %d 条\n", sent);

    drain(fd_a, "A(8 KiB 档)");
    drain(fd_b, "B(128 KiB 档)");

    close(fd_a);
    close(fd_b);
    close(sender);
    printf("\n");

    /* ===================== 段3：满载后缩容 ===================== */
    printf("=== 段3 大档灌满后 128 KiB -> 8 KiB 缩容 ===\n");
    fd_c = bind_udp(&c);
    got = set_rcvbuf(fd_c, KIB(128));
    printf("  C 申请 %6d B -> 读回 %6d B\n", KIB(128), got);

    sender = bind_udp(&cap);   /* 复用结构体，段内一次用完就关 */
    sent = 0;
    for (int seq = 0; seq < BATCH; seq++) {
        char pkt[PKT_SIZE];
        uint32_t net_seq = htonl((uint32_t)seq);
        memset(pkt, seq & 0xFF, sizeof(pkt));
        memcpy(pkt, &net_seq, sizeof(net_seq));
        if (sendto(sender, pkt, sizeof(pkt), 0, (struct sockaddr *)&c, sizeof(c)) < 0) {
            perror("sendto -> C"); break;
        }
        sent++;
    }
    printf("  灌入 C: %d 条（读之前）\n", sent);

    got = set_rcvbuf(fd_c, KIB(8));
    printf("  缩容后读回 = %d B\n", got);
    drain(fd_c, "缩容后读老报文");   /* 缩容是否丢掉已排队数据，看这一行 */

    sent = 0;
    for (int seq = 0; seq < BATCH; seq++) {
        char pkt[PKT_SIZE];
        uint32_t net_seq = htonl((uint32_t)seq);
        memset(pkt, seq & 0xFF, sizeof(pkt));
        memcpy(pkt, &net_seq, sizeof(net_seq));
        if (sendto(sender, pkt, sizeof(pkt), 0, (struct sockaddr *)&c, sizeof(c)) < 0) {
            perror("sendto -> C 重发"); break;
        }
        sent++;
    }
    printf("  读空后重发: %d 条\n", sent);
    drain(fd_c, "重发后       ");

    close(fd_c);
    close(sender);
    printf("\n");

    /* ===================== 段4：上下限 ===================== */
    printf("=== 段4 请求值撞上限 / 撞下限 ===\n");
    fd_cap = bind_udp(&cap);
    x = set_rcvbuf(fd_cap, KIB(1024));
    printf("  申请 %7d B -> 读回 %7d B | 2 × rmem_max = %ld B\n",
           KIB(1024), x, rmem_max > 0 ? 2 * rmem_max : -1L);
    x = set_rcvbuf(fd_cap, 1);
    printf("  申请 %7d B -> 读回 %7d B (下限)\n", 1, x);
    close(fd_cap);

    return 0;
}
