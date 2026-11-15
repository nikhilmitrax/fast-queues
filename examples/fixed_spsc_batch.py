from fast_multiprocessing import FixedSpscQueue


def main() -> None:
    record_size = 64
    batch_size = 8192
    record = bytes(range(record_size))
    packed = record * batch_size
    output = bytearray(len(packed))

    with FixedSpscQueue(capacity=16384, record_size=record_size) as queue:
        sent = queue.put_batch(packed)
        received = queue.get_batch_into(output)
        assert sent == received == batch_size
        assert output == packed
        print(f"round-tripped {received} packed {record_size}-byte records")


if __name__ == "__main__":
    main()
