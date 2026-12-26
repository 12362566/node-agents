"""调用方身份：从一条已连接的 Unix 套接字上读取调用方的进程号、用户号和组号"""
import socket
import struct


def read_peer_credentials(sock: socket.socket) -> tuple[int, int, int]:
    """读取连接另一端的进程号、用户号和组号。

    服务端用这个函数识别是哪个进程发起了这次调用。
    """
    # 12 字节正好容纳三个 32 位整数：进程号、用户号、组号。
    pid, uid, gid = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    return pid, uid, gid
