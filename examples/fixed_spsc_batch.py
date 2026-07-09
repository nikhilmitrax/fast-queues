from fast_multiprocessing import FixedSpscQueue


def main() -> None:
    record_size = 64
    batch_size = 8192
    queue = FixedSpscQueue(capacity=16384, record_size=record_size)
    record = bytes(range(record_size))
    packed = record * batch_size
    output = bytearray(len(packed))

    try:
        sent = queue.put_many_from_bytes(packed, batch_size)
        received = queue.get_many_into_count(output, batch_size)
        assert sent == received == batch_size
        assert output == packed
        print(f"round-tripped {received} packed {record_size}-byte records")
    finally:
        queue.close()


if __name__ == "__main__":
    main()
