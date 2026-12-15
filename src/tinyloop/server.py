"""
A small TCP server to test the tinyloop
"""

import socket

from tinyloop.loop import read_wait, spawn, write_wait

HOST = "127.0.0.1"


async def server(n: int):
    for i in range(n):
        listener = make_listener()
        await read_wait(listener)
        conn, _ = listener.accept()
        conn.setblocking(False)
        await spawn(handler_task(conn))


async def handler_task(conn: socket.socket) -> None:
    while True:
        await read_wait(conn)
        b = conn.recv(1024)
        if not b:
            conn.close()
            return
        await write_wait(conn)
        conn.sendall(b)


async def client_task(port: int, msg: str) -> str:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect((HOST, port))
    sock.setblocking(False)

    await write_wait(sock)
    sock.send(msg.encode())
    await read_wait(sock)


def make_listener():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind((HOST, 0))
    sock.listen()
    return sock


async def main():
    s = server(2)
