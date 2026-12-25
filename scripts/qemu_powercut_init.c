/* Minimal static init for scripts/qemu_powercut.py: mounts devtmpfs/proc/sys,
 * mounts the raw ext4 virtio disk on /mnt, and execs /bin/powercut_probe with
 * arguments from the kernel cmdline (pcmode=, pcdir=, pcarg=). */
#define _GNU_SOURCE
#include <sys/mount.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>
#include <string.h>

static int cmdline_value(const char *cmd, const char *key, char *out, size_t cap) {
    const char *p = cmd;
    size_t klen = strlen(key);
    while ((p = strstr(p, key)) != NULL) {
        if ((p == cmd || p[-1] == ' ') && p[klen] == '=') {
            p += klen + 1;
            size_t n = 0;
            while (p[n] && p[n] != ' ' && p[n] != '\n' && n + 1 < cap) {
                out[n] = p[n];
                n++;
            }
            out[n] = '\0';
            return 0;
        }
        p += klen;
    }
    return -1;
}

int main(void) {
    mkdir("/proc", 0555);
    mkdir("/sys", 0555);
    mkdir("/dev", 0755);
    mkdir("/mnt", 0755);
    mkdir("/bin", 0755);
    mount("devtmpfs", "/dev", "devtmpfs", 0, "");
    mount("proc", "/proc", "proc", 0, "");
    mount("sysfs", "/sys", "sysfs", 0, "");
    if (mount("/dev/vda", "/mnt", "ext4", 0, "") != 0) {
        printf("INIT: ext4 mount failed\n");
        fflush(stdout);
    }
    char buf[1024];
    int fd = open("/proc/cmdline", O_RDONLY);
    ssize_t n = fd >= 0 ? read(fd, buf, sizeof(buf) - 1) : -1;
    if (fd >= 0) close(fd);
    if (n < 0) n = 0;
    buf[n] = '\0';
    char mode[32] = "write";
    char dir[128] = "/mnt/pc";
    char arg[32] = "200";
    cmdline_value(buf, "pcmode", mode, sizeof(mode));
    cmdline_value(buf, "pcdir", dir, sizeof(dir));
    cmdline_value(buf, "pcarg", arg, sizeof(arg));
    printf("INIT: mode=%s dir=%s arg=%s\n", mode, dir, arg);
    fflush(stdout);
    char *argv[] = {"powercut_probe", mode, dir, arg, NULL};
    execv("/bin/powercut_probe", argv);
    printf("INIT: exec failed\n");
    fflush(stdout);
    for (;;) pause();
}
