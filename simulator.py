import random
import threading
import time
from queue import Empty, Queue

N = 3


def concurrent(a, b):
    a_le_b = all(x <= y for x, y in zip(a, b))
    b_le_a = all(y <= x for x, y in zip(a, b))
    return not a_le_b and not b_le_a


class Clock:
    def __init__(self, pid):
        self.pid = pid
        self.lamport = 0
        self.vector = [0] * N

    def tick(self):
        self.lamport += 1
        self.vector[self.pid] += 1

    def snapshot(self):
        return self.pid, self.lamport, tuple(self.vector)

    def receive(self, remote_lamport, remote_vector):
        conflict = concurrent(self.vector, remote_vector)
        self.lamport = max(self.lamport, remote_lamport) + 1
        self.vector = [
            max(x, y) for x, y in zip(self.vector, remote_vector)
        ]
        self.vector[self.pid] += 1
        return conflict

def worker(pid, inboxes, output):
    clock = Clock(pid)
    rng = random.Random()
    finished = 0

    def log(event):
        output.put(
            f'[P{pid}] {event} | Lamport: {clock.lamport} '
            f'| Vector: {clock.vector}'
        )

    def receive(message):
        nonlocal finished
        if message is None:
            finished += 1
            return

        sender, remote_lamport, remote_vector = message
        before = clock.vector.copy()

        if clock.receive(remote_lamport, remote_vector):
            output.put(
                f'[P{pid}] CONFLICT DETECTED with P{sender}! '
                f'Vector {before} || {list(remote_vector)}'
            )

        log(f'RECV MSG from P{sender}')

    for _ in range(15):
        event = rng.choice(('LOCAL', 'SEND', 'RECV'))

        if event == 'RECV':
            try:
                receive(inboxes[pid].get_nowait())
            except Empty:
                pass
        else:
            clock.tick()

            if event == 'SEND':
                target = rng.choice([
                    j for j in range(N) if j != pid
                ])
                log(f'SEND MSG to P{target}')
                inboxes[target].put(clock.snapshot())
            else:
                log('LOCAL EVENT')

        time.sleep(rng.uniform(0.01, 0.03))

    # Thông báo: tiến trình này không gửi thêm dữ liệu nữa.
    for target in range(N):
        if target != pid:
            inboxes[target].put(None)

    while finished < N - 1:
        receive(inboxes[pid].get())

    output.put(None)

def run():
    inboxes = [Queue() for _ in range(N)]
    output = Queue()

    threads = [
        threading.Thread(
            target=worker,
            args=(i, inboxes, output)
        )
        for i in range(N)
    ]

    for thread in threads:
        thread.start()

    finished = 0
    while finished < N:
        line = output.get()
        if line is None:
            finished += 1
        else:
            print(line)

    for thread in threads:
        thread.join()


if __name__ == '__main__':
    run()