import multiprocessing as mp

from fast_multiprocessing import Queue


def produce(queue: Queue, count: int) -> None:
    for index in range(count):
        queue.put(index.to_bytes(8, "little"))


def main() -> None:
    count = 100
    context = mp.get_context("spawn")
    with Queue(capacity=1024, slot_size=8) as queue:
        child = context.Process(target=produce, args=(queue, count))
        child.start()
        try:
            values = [
                int.from_bytes(queue.get(timeout=5.0), "little")
                for _ in range(count)
            ]
            child.join(5.0)
            if child.exitcode != 0:
                raise RuntimeError(f"producer exited with {child.exitcode}")
            assert values == list(range(count))
            print(f"received {count} ordered records from a spawned process")
        finally:
            if child.is_alive():
                child.terminate()
                child.join()


if __name__ == "__main__":
    main()
