import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def _rust_function_body(source: str, name: str) -> str:
    markers = (
        f"pub fn {name}(",
        f"pub fn {name}<",
        f"pub unsafe fn {name}(",
        f"pub unsafe fn {name}<",
        f"unsafe fn {name}(",
        f"unsafe fn {name}<",
        f"fn {name}(",
        f"fn {name}<",
    )
    start = min(
        (source.index(marker) for marker in markers if marker in source),
        default=-1,
    )
    if start < 0:
        raise AssertionError(f"could not find function {name}")
    brace = source.index("{", start)
    depth = 0
    for index in range(brace, len(source)):
        char = source[index]
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return source[brace : index + 1]
    raise AssertionError(f"could not find end of function {name}")


def _rust_blocks_after_marker(source: str, marker: str) -> list[str]:
    blocks: list[str] = []
    search_from = 0
    while True:
        start = source.find(marker, search_from)
        if start < 0:
            return blocks
        brace = source.index("{", start)
        depth = 0
        for index in range(brace, len(source)):
            char = source[index]
            if char == "{":
                depth += 1
            elif char == "}":
                depth -= 1
                if depth == 0:
                    blocks.append(source[brace : index + 1])
                    search_from = index + 1
                    break
        else:
            raise AssertionError(f"could not find block after {marker}")


class SourceFastPathTests(unittest.TestCase):
    def test_queue_receive_methods_do_not_allocate_for_capacity_one_fast_paths(self) -> None:
        source = (ROOT / "src" / "queue.rs").read_text()

        for name in ("get", "get_many", "get_many_into", "get_many_into_lengths"):
            body = _rust_function_body(source, name)
            self.assertNotIn("get_loop(", body, name)
            self.assertNotIn("self.ring.capacity() == 1", body, name)

    def test_fixed_queue_receive_methods_do_not_allocate_for_capacity_one_fast_paths(self) -> None:
        source = (ROOT / "src" / "fixed_queue.rs").read_text()

        for name in ("get", "get_many"):
            body = _rust_function_body(source, name)
            self.assertNotIn("get_fixed_vec_loop(", body, name)
            self.assertNotIn("self.ring.capacity() == 1", body, name)

    def test_variable_queue_put_from_uses_single_raw_pointer_loop(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_from")

                self.assertNotIn("put_loop", body)
                self.assertIn("put_from_ptr_loop", body)

    def test_fixed_spsc_put_from_uses_single_raw_pointer_loop(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_queue.rs").read_text()
        body = _rust_function_body(source, "put_from")

        self.assertNotIn("put_loop", body)
        self.assertIn("put_from_ptr_loop", body)

    def test_queue_put_from_copies_while_detached_from_python(self) -> None:
        source = (ROOT / "src" / "queue.rs").read_text()
        body = _rust_function_body(source, "put_from")

        self.assertNotIn("put_claim_loop", body)
        self.assertNotIn("claim.as_mut_slice()", body)

    def test_fixed_spsc_put_uses_single_raw_pointer_loop(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_queue.rs").read_text()
        body = _rust_function_body(source, "put")

        self.assertNotIn("put_loop", body)
        self.assertIn("put_from_ptr_loop", body)

    def test_variable_queue_put_uses_single_raw_pointer_loop(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put")

                self.assertNotIn("put_loop", body)
                self.assertIn("put_from_ptr_loop", body)

    def test_variable_ring_single_put_from_ptr_is_not_claim_or_batch_wrapper(
        self,
    ) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_put_from_ptr")

                self.assertNotIn("try_claim_put", body)
                self.assertNotIn("try_put_many_from_ptr_nonempty", body)
                self.assertIn("copy_nonoverlapping", body)
                self.assertIn("slot.len.store", body)

    def test_variable_ring_single_record_paths_cache_layout_metadata(self) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in (
                "try_put_from_ptr",
                "try_put_full_slot_from_ptr",
                "try_get_into_ptr",
                "try_get_fixed_into_ptr_unchecked",
                "try_get_fixed_into_ptr",
            ):
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let slot_size = self.layout.slot_size;", body)
                    self.assertIn("let payload_offset = self.layout.payload_offset;", body)
                    self.assertIn("let capacity = self.layout.capacity as u64;", body)
                    self.assertIn("let capacity_mask = self.layout.capacity_mask;", body)
                    self.assertIn("let base = self.base();", body)
                    self.assertIn("let payload_base = base.add(payload_offset);", body)
                    self.assertIn("payload_base.add(index * slot_size)", body)
                    self.assertNotIn(
                        "payload_ptr_from_parts(base, payload_offset, slot_size, index)",
                        body,
                    )
                    self.assertNotIn("payload_ptr(self.base(), &self.layout, index)", body)
                    self.assertNotIn("slot_meta_ptr(self.base(), &self.layout, index)", body)

    def test_variable_ring_single_put_delays_payload_base_until_copy_branch(
        self,
    ) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_put_from_ptr")

                copy_branch_start = body.index("if payload_size > 0")
                before_copy_branch = body[:copy_branch_start]
                copy_branch = body[copy_branch_start:]

                self.assertNotIn("let payload_offset = self.layout.payload_offset;", before_copy_branch)
                self.assertNotIn("let payload_base = base.add(payload_offset);", before_copy_branch)
                self.assertIn("let payload_offset = self.layout.payload_offset;", copy_branch)
                self.assertIn("let payload_base = base.add(payload_offset);", copy_branch)

    def test_variable_ring_single_get_delays_payload_base_until_copy_branch(
        self,
    ) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_get_into_ptr")

                copy_branch_start = body.index("if len > 0")
                before_copy_branch = body[:copy_branch_start]
                copy_branch = body[copy_branch_start:]

                self.assertNotIn("let payload_offset = self.layout.payload_offset;", before_copy_branch)
                self.assertNotIn("let payload_base = base.add(payload_offset);", before_copy_branch)
                self.assertIn("let payload_offset = self.layout.payload_offset;", copy_branch)
                self.assertIn("let payload_base = base.add(payload_offset);", copy_branch)

    def test_shared_ring_single_paths_cache_slot_metadata_offset(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_from_ptr",
            "try_put_full_slot_from_ptr",
            "try_put_fixed_from_ptr",
            "try_claim_put",
            "try_get",
            "try_get_into_ptr",
            "try_get_fixed_into_ptr_unchecked",
            "try_get_fixed_into_ptr",
            "try_get_claim",
            "try_get_fixed_claim",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slots_offset = self.layout.slots_offset;", body)
                self.assertIn("let slots_base = base.add(slots_offset) as *mut SlotMeta;", body)
                if name in (
                    "try_get_many_fixed_into_ptr_unchecked_nonempty",
                    "try_get_many_full_slots_into_ptr_nonempty",
                ):
                    self.assertIn("release_claimed_sequences(", body)
                else:
                    self.assertIn("slots_base.add(index)", body)
                self.assertNotIn("slot_meta_ptr_from_parts(base, slots_offset, index)", body)
                self.assertNotIn("slot_meta_ptr(base, &self.layout, index)", body)

    def test_spsc_ring_single_paths_cache_slot_metadata_offset(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_put_from_ptr",
            "try_put_full_slot_from_ptr",
            "try_claim_put",
            "try_get_claim",
            "try_get_into_ptr",
            "try_get_fixed_into_ptr_unchecked",
            "try_get_fixed_into_ptr",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slots_offset = self.layout.slots_offset;", body)
                self.assertIn("let slots_base = base.add(slots_offset) as *mut SlotMeta;", body)
                self.assertIn("slots_base.add(index)", body)
                self.assertNotIn("slot_meta_ptr_from_parts(base, slots_offset, index)", body)
                self.assertNotIn("slot_meta_ptr(base, &self.layout, index)", body)

    def test_shared_ring_single_claim_paths_cache_base_pointer(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_fixed_from_ptr",
            "try_claim_put",
            "try_get",
            "try_get_claim",
            "try_get_fixed_claim",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertNotIn("self.base()", body_after_base)
                self.assertNotIn("self.header()", body)
                self.assertNotIn("slot_meta_ptr(self.base(), &self.layout, index)", body)
                self.assertNotIn("payload_ptr(self.base(), &self.layout, index)", body)
                self.assertIn("header_ptr(base, &self.layout)", body)

    def test_shared_ring_direct_single_copy_paths_cache_payload_base_pointer(
        self,
    ) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in ("try_put_fixed_from_ptr", "try_get"):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let payload_base = base.add(payload_offset);", body)
                self.assertIn("payload_base.add(index * slot_size)", body)
                self.assertNotIn(
                    "payload_ptr_from_parts(base, payload_offset, slot_size, index)",
                    body,
                )

    def test_shared_ring_removes_unused_payload_pointer_helper(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()

        self.assertNotIn("unsafe fn payload_ptr_from_parts(", source)

    def test_spsc_ring_removes_unused_payload_pointer_helper(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()

        self.assertNotIn("unsafe fn payload_ptr_from_parts(", source)

    def test_shared_ring_claim_objects_cache_ring_metadata(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        pointer_start = source.index("struct ClaimPointers")
        pointer_end = source.index("}", pointer_start)
        pointer_body = source[pointer_start:pointer_end]

        self.assertIn("payload_base: usize", pointer_body)
        self.assertIn("slots_base: usize", pointer_body)
        self.assertNotIn("\n    base: usize,", pointer_body)
        self.assertNotIn("base: *mut u8", pointer_body)
        self.assertNotIn("payload_offset: usize", pointer_body)
        self.assertNotIn("slots_offset: usize", pointer_body)
        self.assertIn("fn slot_ptr(self, index: usize) -> *mut SlotMeta", source)
        self.assertNotIn("fn base_ptr(", source)

        for name in (
            "ClaimedSlot",
            "ClaimedMessage",
            "ClaimedMessages",
            "FixedClaimedMessage",
            "FixedClaimedMessages",
        ):
            with self.subTest(struct=name):
                start = source.index(f"pub struct {name}")
                end = source.index("}", start)
                struct_body = source[start:end]

                self.assertIn("ptrs: ClaimPointers", struct_body)

        impl_ranges = (
            ("ClaimedSlot", "impl ClaimedSlot", "impl Drop for ClaimedSlot"),
            ("ClaimedMessage", "impl ClaimedMessage", "impl ClaimedMessages"),
            ("ClaimedMessages", "impl ClaimedMessages", "impl Drop for ClaimedMessages"),
            (
                "FixedClaimedMessage",
                "impl FixedClaimedMessage",
                "impl Drop for FixedClaimedMessage",
            ),
            (
                "FixedClaimedMessages",
                "impl FixedClaimedMessages",
                "impl Drop for FixedClaimedMessages",
            ),
        )
        for name, start_marker, end_marker in impl_ranges:
            with self.subTest(impl=name):
                start = source.index(start_marker)
                end = source.index(end_marker, start)
                impl_body = source[start:end]

                self.assertIn("self.ptrs", impl_body)
                self.assertNotIn("self.ring.base()", impl_body)
                self.assertNotIn("self.ring.layout", impl_body)
                self.assertIn("payload_base_ptr()", impl_body)
                self.assertNotIn("payload_ptr_from_parts(", impl_body)
                self.assertNotIn("self.ptrs.payload_offset", impl_body)
                if name == "FixedClaimedMessages":
                    self.assertIn("self.ptrs.slots_base as *mut SlotMeta", impl_body)
                else:
                    self.assertIn("slot_ptr(", impl_body)
                self.assertNotIn("slot_meta_ptr_from_parts(", impl_body)
                self.assertNotIn("self.ptrs.base_ptr()", impl_body)
                self.assertNotIn("self.ptrs.slots_offset", impl_body)

    def test_spsc_ring_claim_objects_cache_ring_metadata(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        self.assertIn("struct SpscClaimPointers", source)
        pointer_start = source.index("struct SpscClaimPointers")
        pointer_end = source.index("}", pointer_start)
        pointer_body = source[pointer_start:pointer_end]

        self.assertIn("header: usize", pointer_body)
        self.assertIn("payload_base: usize", pointer_body)
        self.assertIn("slots_base: usize", pointer_body)
        self.assertNotIn("\n    base: usize,", pointer_body)
        self.assertNotIn("base: *mut u8", pointer_body)
        self.assertNotIn("header: *mut Header", pointer_body)
        self.assertNotIn("payload_offset: usize", pointer_body)
        self.assertNotIn("slots_offset: usize", pointer_body)
        self.assertIn("fn slot_ptr(self, index: usize) -> *mut SlotMeta", source)
        self.assertNotIn("fn base_ptr(", source)

        for name in (
            "SpscClaimedSlot",
            "SpscClaimedMessage",
            "SpscClaimedMessages",
        ):
            with self.subTest(struct=name):
                start = source.index(f"pub struct {name}")
                end = source.index("}", start)
                struct_body = source[start:end]

                self.assertIn("ptrs: SpscClaimPointers", struct_body)

        impl_ranges = (
            ("SpscClaimedSlot", "impl SpscClaimedSlot", "impl Drop for SpscClaimedSlot"),
            ("SpscClaimedMessage", "impl SpscClaimedMessage", "impl SpscClaimedMessages"),
            ("SpscClaimedMessages", "impl SpscClaimedMessages", "impl Drop for SpscClaimedMessages"),
        )
        for name, start_marker, end_marker in impl_ranges:
            with self.subTest(impl=name):
                start = source.index(start_marker)
                end = source.index(end_marker, start)
                impl_body = source[start:end]

                self.assertIn("self.ptrs", impl_body)
                self.assertNotIn("self.ring.base()", impl_body)
                self.assertNotIn("self.ring.layout", impl_body)
                self.assertNotIn("self.ring.header()", impl_body)
                self.assertIn("payload_base_ptr()", impl_body)
                self.assertNotIn("payload_ptr_from_parts(", impl_body)
                self.assertNotIn("self.ptrs.payload_offset", impl_body)
                self.assertIn("slot_ptr(", impl_body)
                self.assertNotIn("slot_meta_ptr_from_parts(", impl_body)
                self.assertNotIn("self.ptrs.base_ptr()", impl_body)
                self.assertNotIn("self.ptrs.slots_offset", impl_body)

    def test_fixed_spsc_claim_objects_cache_ring_metadata(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        self.assertIn("struct FixedSpscClaimPointers", source)
        pointer_start = source.index("struct FixedSpscClaimPointers")
        pointer_end = source.index("}", pointer_start)
        pointer_body = source[pointer_start:pointer_end]

        self.assertIn("header: usize", pointer_body)
        self.assertIn("payload_base: usize", pointer_body)
        self.assertNotIn("\n    base: usize,", pointer_body)
        self.assertNotIn("base: *mut u8", pointer_body)
        self.assertNotIn("header: *mut Header", pointer_body)
        self.assertNotIn("payload_offset: usize", pointer_body)
        self.assertNotIn("fn base_ptr(", source)
        self.assertNotIn("unsafe fn payload_ptr_from_parts(", source)

        for name in ("FixedSpscClaimedRecord", "FixedSpscClaimedRecords"):
            with self.subTest(struct=name):
                start = source.index(f"pub struct {name}")
                end = source.index("}", start)
                struct_body = source[start:end]

                self.assertIn("ptrs: FixedSpscClaimPointers", struct_body)

        impl_ranges = (
            (
                "FixedSpscClaimedRecord",
                "impl FixedSpscClaimedRecord",
                "impl Drop for FixedSpscClaimedRecord",
            ),
            (
                "FixedSpscClaimedRecords",
                "impl FixedSpscClaimedRecords",
                "impl Drop for FixedSpscClaimedRecords",
            ),
        )
        for name, start_marker, end_marker in impl_ranges:
            with self.subTest(impl=name):
                start = source.index(start_marker)
                end = source.index(end_marker, start)
                impl_body = source[start:end]

                self.assertIn("self.ptrs", impl_body)
                self.assertNotIn("self.ring.base()", impl_body)
                self.assertNotIn("self.ring.layout", impl_body)
                self.assertNotIn("self.ring.header()", impl_body)
                self.assertIn("payload_base_ptr()", impl_body)
                self.assertNotIn("payload_ptr_from_parts(", impl_body)
                self.assertNotIn("self.ptrs.payload_offset", impl_body)

    def test_variable_single_full_slot_put_uses_full_slot_ring_path(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_from_ptr_loop")

                self.assertIn("put_full_slot_from_ptr_loop", body)

        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_put_full_slot_from_ptr")

                self.assertNotIn("try_put_many_full_slots_from_ptr_nonempty", body)
                self.assertNotIn("payload_size", body)
                self.assertIn("copy_nonoverlapping", body)
                self.assertIn("slot.len", body)
                self.assertIn("slot_size as u32", body)

    def test_variable_public_single_full_slot_puts_call_full_slot_loop(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                for name in (
                    "put",
                    "put_many",
                    "put_from",
                    "put_many_repeated",
                    "put_many_from",
                    "put_many_from_bytes",
                ):
                    body = _rust_function_body(source, name)

                    self.assertIn("put_full_slot_from_ptr_loop", body, name)

    def test_variable_public_send_paths_cache_slot_size(self) -> None:
        expected_snippets = {
            "put": ("payload_size > slot_size", "payload_size == slot_size"),
            "put_many_repeated": (
                "payload_size > slot_size",
                "payload_size == slot_size",
            ),
            "put_from": ("payload_len > slot_size", "payload_len == slot_size"),
            "put_many_from": (
                "payload_size > slot_size",
                "payload_size == slot_size",
            ),
            "put_many_from_bytes": (
                "payload_size > slot_size",
                "payload_size == slot_size",
            ),
        }
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name, snippets in expected_snippets.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let slot_size = self.ring.slot_size();", body)
                    self.assertEqual(body.count("self.ring.slot_size()"), 1)
                    for snippet in snippets:
                        self.assertIn(snippet, body)

    def test_variable_byte_slice_send_paths_cache_payload_size(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in ("put", "put_many_repeated"):
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let payload_size = data.len();", body)
                    self.assertEqual(body.count("data.len()"), 1)
                    self.assertIn("payload_size > slot_size", body)
                    self.assertIn("payload_size == slot_size", body)

    def test_fixed_public_send_paths_cache_record_size(self) -> None:
        getter_by_path = {
            "fixed_queue.rs": "self.ring.slot_size()",
            "fixed_spsc_queue.rs": "self.ring.record_size()",
        }
        methods = (
            "put",
            "put_many",
            "put_many_repeated",
            "put_from",
            "put_many_from",
            "put_many_from_bytes",
        )
        for path, getter in getter_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for name in methods:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn(f"let record_size = {getter};", body)
                    self.assertEqual(body.count(getter), 1)
                    self.assertNotIn("self.validate_record_size(", body)

                    if name == "put_many":
                        self.assertIn(
                            "repeated_fixed_bytes_batch(list, tuple, record_size)",
                            body,
                        )
                        self.assertIn("validate_record_size_value(payload.len(), record_size)", body)
                    if name in ("put_many_from", "put_many_from_bytes"):
                        self.assertIn(
                            "required_len_from_record_size(record_size, max_messages)",
                            body,
                        )

    def test_fixed_public_receive_buffer_paths_cache_record_size(self) -> None:
        getter_by_path = {
            "fixed_queue.rs": "self.ring.slot_size()",
            "fixed_spsc_queue.rs": "self.ring.record_size()",
        }
        snippets_by_method = {
            "get_many_into": (
                "get_many_fixed_into_count_unchecked_with_record_size(",
                "vec![record_size; count]",
            ),
            "get_many_into_lengths": (
                "buffer_len < record_size",
                "required_len_from_record_size(record_size, max_messages)",
            ),
            "get_many_into_count": (
                "get_many_fixed_into_count_unchecked_with_record_size(",
            ),
            "get_many_into_packed_count": (
                "get_many_fixed_into_count_unchecked_with_record_size(",
            ),
            "get_many_fixed_into_count_unchecked": (
                "get_many_fixed_into_count_unchecked_with_record_size(",
            ),
            "get_many_fixed_into_lengths_unchecked": (
                "buffer_len < record_size",
                "validate_record_size_value(payload_size, record_size)",
                "required_len_from_record_size(record_size, max_messages)",
            ),
            "get_into": (
                "buffer_len < record_size",
            ),
        }
        for path, getter in getter_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for name, snippets in snippets_by_method.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn(f"let record_size = {getter};", body)
                    self.assertEqual(body.count(getter), 1)
                    self.assertNotIn("self.validate_record_size(", body)
                    self.assertNotIn("self.required_len(", body)
                    for snippet in snippets:
                        self.assertIn(snippet, body)

    def test_fixed_receive_copy_loops_reuse_cached_record_size(self) -> None:
        getter_by_path = {
            "fixed_queue.rs": "self.ring.slot_size()",
            "fixed_spsc_queue.rs": "self.ring.record_size()",
        }
        for path, getter in getter_by_path.items():
            source = (ROOT / "src" / path).read_text()

            with self.subTest(path=path, name="get_many_into_count_loop"):
                body = _rust_function_body(source, "get_many_into_count_loop")

                self.assertNotIn(getter, body)
                self.assertIn("let mut target = target_addr as *mut u8;", body)
                self.assertIn("target = unsafe { target.add(loaded * record_size) };", body)
                self.assertNotIn("target_addr + target_offset", body)
                self.assertNotIn("count * record_size", body)

            with self.subTest(path=path, name="get_many_into_u64_lengths_loop"):
                body = _rust_function_body(source, "get_many_into_u64_lengths_loop")

                self.assertNotIn(getter, body)
                self.assertIn(
                    "get_many_into_count_loop(target_addr, record_size, max_messages",
                    body,
                )
                self.assertIn(
                    "fill_repeated_u64_lengths(lengths_addr, record_size, copied)",
                    body,
                )

            with self.subTest(path=path, name="get_many_fixed_into_lengths_unchecked_loop"):
                body = _rust_function_body(
                    source,
                    "get_many_fixed_into_lengths_unchecked_loop",
                )

                self.assertNotIn(getter, body)
                self.assertIn(
                    "get_many_into_count_loop(target_addr, record_size, max_messages",
                    body,
                )

    def test_fixed_put_many_from_loop_reuses_cached_record_size(self) -> None:
        getter_by_path = {
            "fixed_queue.rs": "self.ring.slot_size()",
            "fixed_spsc_queue.rs": "self.ring.record_size()",
        }
        for path, getter in getter_by_path.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many_from_loop")

                self.assertNotIn(getter, body)
                self.assertIn("let mut source = source_addr as *const u8;", body)
                self.assertIn("source = unsafe { source.add(count * record_size) };", body)
                self.assertNotIn("source_addr + source_offset", body)
                self.assertNotIn("source_offset += count * record_size;", body)
                self.assertNotIn("written * record_size", body)

    def test_send_loops_advance_pointer_cursors_instead_of_byte_offsets(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()

            with self.subTest(path=path, name="put_many_from_loop"):
                body = _rust_function_body(source, "put_many_from_loop")

                self.assertIn("let mut source = source_addr as *const u8;", body)
                self.assertIn("source = unsafe { source.add(count * payload_size) };", body)
                self.assertNotIn("let mut source_offset = 0;", body)
                self.assertNotIn("source_addr + source_offset", body)
                self.assertNotIn("written * payload_size", body)

            with self.subTest(path=path, name="put_many_payloads_loop"):
                body = _rust_function_body(source, "put_many_payloads_loop")

                payload_type = (
                    "SharedBatchPayload" if path == "queue.rs" else "SpscBatchPayload"
                )
                self.assertIn(
                    f"let mut payloads = payloads_addr as *const {payload_type};",
                    body,
                )
                self.assertIn("payloads = unsafe { payloads.add(count) };", body)
                self.assertNotIn("let mut payloads_offset = 0;", body)
                self.assertNotIn("payloads_addr + payloads_offset", body)
                self.assertNotIn("written * size_of::<", body)

            with self.subTest(path=path, name="get_many_fixed_into_count_unchecked_loop"):
                body = _rust_function_body(source, "get_many_fixed_into_count_unchecked_loop")

                self.assertIn("let mut target = target_addr as *mut u8;", body)
                self.assertIn("target = unsafe { target.add(loaded * payload_size) };", body)
                self.assertNotIn("let mut target_offset = 0;", body)
                self.assertNotIn("target_addr + target_offset", body)
                self.assertNotIn("count * payload_size", body)

        for path in ("fixed_queue.rs", "fixed_spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()

            with self.subTest(path=path, name="put_many_from_loop"):
                body = _rust_function_body(source, "put_many_from_loop")

                self.assertIn("let mut source = source_addr as *const u8;", body)
                self.assertIn("source = unsafe { source.add(count * record_size) };", body)
                self.assertNotIn("let mut source_offset = 0;", body)
                self.assertNotIn("source_addr + source_offset", body)
                self.assertNotIn("written * record_size", body)

            with self.subTest(path=path, name="put_many_ptr_array_loop"):
                body = _rust_function_body(source, "put_many_ptr_array_loop")

                self.assertIn("let mut source_ptrs = source_ptrs_addr as *const usize;", body)
                self.assertIn("source_ptrs = unsafe { source_ptrs.add(count) };", body)
                self.assertNotIn("let mut source_ptrs_offset = 0;", body)
                self.assertNotIn("source_ptrs_addr + source_ptrs_offset", body)
                self.assertNotIn("written * size_of::<", body)

    def test_ring_receive_batch_loops_advance_target_pointer_cursors(
        self,
    ) -> None:
        cases_by_path = {
            "ring.rs": {
                "try_get_many_into_ptr_nonempty": "target_stride",
                "try_get_many_into_ptr_with_lengths": "target_stride",
                "try_get_many_into_ptr_with_u64_lengths": "target_stride",
                "copy_packed_records_from_slots_unchecked": "payload_size",
            },
            "spsc_ring.rs": {
                "try_get_many_into_ptr_nonempty": "target_stride",
                "try_get_many_into_ptr_with_lengths": "target_stride",
                "try_get_many_into_ptr_with_u64_lengths": "target_stride",
                "copy_packed_records_from_slots_unchecked": "payload_size",
            },
        }
        for path, cases in cases_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for name, stride in cases.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let mut target_ptr = target;", body)
                    self.assertIn("target_ptr", body)
                    self.assertIn(f"target_ptr = target_ptr.add({stride});", body)
                    self.assertNotIn("let mut target_offset = 0;", body)
                    self.assertNotIn("target.add(target_offset)", body)
                    self.assertNotIn(f"target_offset += {stride};", body)
                    self.assertNotIn("target.add(offset *", body)

    def test_packed_send_helpers_advance_source_pointer_cursors(self) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "copy_packed_records_into_slots")

                self.assertIn("let mut source_ptr = source;", body)
                self.assertIn("source_ptr", body)
                self.assertIn("source_ptr = source_ptr.add(payload_size);", body)
                self.assertNotIn("let mut source_offset = 0;", body)
                self.assertNotIn("source.add(source_offset)", body)
                self.assertNotIn("source_offset += payload_size;", body)
                self.assertNotIn("source.add(offset * payload_size)", body)

    def test_variable_batch_put_wrappers_dispatch_full_slot_before_nonempty_ring_path(
        self,
    ) -> None:
        cases = {
            "ring.rs": (
                (
                    "try_put_many_from_ptr",
                    "try_put_many_from_ptr_nonempty",
                    "try_put_many_full_slots_from_ptr_nonempty(source, max_messages)",
                ),
                (
                    "try_put_many_repeated_from_ptr",
                    "try_put_many_repeated_from_ptr_nonempty",
                    "try_put_many_repeated_full_slots_from_ptr_nonempty(source, max_messages)",
                ),
            ),
            "spsc_ring.rs": (
                (
                    "try_put_many_from_ptr",
                    "try_put_many_from_ptr_nonempty",
                    "try_put_many_full_slots_from_ptr_nonempty(source, max_messages)",
                ),
                (
                    "try_put_many_repeated_from_ptr",
                    "try_put_many_repeated_from_ptr_nonempty",
                    "try_put_many_repeated_full_slots_from_ptr_nonempty(source, max_messages)",
                ),
            ),
        }

        for path, wrappers in cases.items():
            source = (ROOT / "src" / path).read_text()
            for wrapper_name, nonempty_name, full_slot_call in wrappers:
                with self.subTest(path=path, wrapper=wrapper_name):
                    wrapper = _rust_function_body(source, wrapper_name)
                    nonempty = _rust_function_body(source, nonempty_name)

                    self.assertIn("if payload_size == slot_size {", wrapper)
                    self.assertIn(full_slot_call, wrapper)
                    self.assertIn(
                        f"self.{nonempty_name}(source, payload_size, max_messages)",
                        wrapper,
                    )
                    self.assertIn("payload_size < slot_size", nonempty)
                    self.assertNotIn("if payload_size == slot_size", nonempty)
                    self.assertNotIn(full_slot_call, nonempty)

    def test_shared_variable_batch_put_fuses_non_full_slot_copy_and_publish(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        cases = (
            (
                "try_put_many_from_ptr_nonempty",
                "copy_packed_records_into_slots(",
                "source_ptr",
                "source_ptr = source_ptr.add(payload_size);",
            ),
            (
                "try_put_many_repeated_from_ptr_nonempty",
                "copy_repeated_payload_into_slots(",
                "source",
                "",
            ),
        )
        for name, old_helper, source_expr, advance_expr in cases:
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("payload_size < slot_size", body)
                self.assertNotIn("if payload_size == slot_size", body)
                self.assertNotIn("copy_full_slot_records_into_slots(", body)
                self.assertNotIn("copy_repeated_full_slot_records_into_slots(", body)
                zero_branch = body.index("if payload_size == 0")
                else_start = body.index("} else {", zero_branch)
                fused_branch = body[else_start:]
                compact_fused_branch = "".join(fused_branch.split())
                self.assertIn("let payload_base = base.add(payload_offset);", fused_branch)
                self.assertIn("let mut publish_sequence = pos + 1;", fused_branch)
                self.assertIn("let mut index = ring_index(pos, capacity, capacity_mask);", fused_branch)
                self.assertIn(
                    "".join(f"std::ptr::copy_nonoverlapping({source_expr},".split()),
                    compact_fused_branch,
                )
                if advance_expr:
                    self.assertIn("let mut source_ptr = source;", fused_branch)
                    self.assertIn(advance_expr, fused_branch)
                self.assertIn("slot.len.store(payload_size as u32, Ordering::Relaxed);", fused_branch)
                self.assertIn("slot.sequence.store(publish_sequence, Ordering::Release);", fused_branch)
                self.assertNotIn(old_helper, body)

    def test_shared_variable_batch_put_delays_payload_offset_until_copy_branch(
        self,
    ) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                zero_branch = body.index("if payload_size == 0")
                before_branches = body[:zero_branch]
                non_empty_copy_branch = body[body.index("} else {", zero_branch) :]

                self.assertNotIn("let payload_offset = self.layout.payload_offset;", before_branches)
                self.assertNotIn("let payload_base = base.add(payload_offset);", before_branches)
                self.assertIn(
                    "let payload_offset = self.layout.payload_offset;",
                    non_empty_copy_branch,
                )
                self.assertIn("let payload_base = base.add(payload_offset);", non_empty_copy_branch)

    def test_spsc_repeated_variable_batch_put_fuses_non_full_slot_copy_and_publish(
        self,
    ) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        body = _rust_function_body(source, "try_put_many_repeated_from_ptr_nonempty")

        self.assertIn("payload_size < slot_size", body)
        self.assertNotIn("if payload_size == slot_size", body)
        self.assertNotIn("copy_repeated_full_slot_records_into_slots(", body)
        zero_branch = body.index("if payload_size == 0")
        else_start = body.index("} else {", zero_branch)
        fused_branch = body[else_start:]
        compact_fused_branch = "".join(fused_branch.split())

        self.assertIn("let payload_base = base.add(payload_offset);", fused_branch)
        self.assertIn("let mut publish_sequence = enqueue_pos + 1;", fused_branch)
        self.assertIn(
            "let mut index = ring_index(enqueue_pos, capacity, capacity_mask);",
            fused_branch,
        )
        self.assertIn(
            "".join("std::ptr::copy_nonoverlapping(source,".split()),
            compact_fused_branch,
        )
        self.assertIn("slot.len.store(payload_size as u32, Ordering::Relaxed);", fused_branch)
        self.assertIn(
            "slot.sequence.store(publish_sequence, Ordering::Release);",
            fused_branch,
        )
        self.assertNotIn("current += 1;", fused_branch)
        self.assertIn("let next_pos = enqueue_pos + claim_count as u64;", fused_branch)
        self.assertNotIn("copy_repeated_payload_into_slots(", body)

    def test_variable_put_many_full_slot_batches_use_pointer_array_metadata(
        self,
    ) -> None:
        cases = {
            "queue.rs": ("SharedBatchPayload", "try_put_many_full_slots_from_ptr_array_nonempty"),
            "spsc_queue.rs": ("SpscBatchPayload", "try_put_many_full_slots_from_ptr_array_nonempty"),
        }
        for path, (payload_type, ring_method) in cases.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                put_many = _rust_function_body(source, "put_many")
                loop_body = _rust_function_body(source, "put_many_full_slot_ptrs_loop")

                self.assertIn("let mut payload_ptrs: Vec<usize> = Vec::new();", put_many)
                self.assertIn("payload_ptrs.resize(repeated_count, first_payload.ptr());", put_many)
                self.assertIn("payload_ptrs.push(payload.ptr());", put_many)
                self.assertIn("self.put_many_full_slot_ptrs_loop(", put_many)
                self.assertIn("self.put_many_payloads_loop(", put_many)
                self.assertIn("let payloads_addr = payloads.as_ptr() as usize;", put_many)
                self.assertIn("let payload_ptrs_addr = payload_ptrs.as_ptr() as usize;", put_many)

                self.assertIn(
                    "let mut source_ptrs = source_ptrs_addr as *const usize;",
                    loop_body,
                )
                self.assertIn(ring_method, loop_body)
                self.assertNotIn(payload_type, loop_body)

    def test_variable_rings_expose_full_slot_pointer_array_batch_send_path(
        self,
    ) -> None:
        cases = {
            "ring.rs": "pos + 1",
            "spsc_ring.rs": "enqueue_pos + 1",
        }
        for path, publish_init in cases.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                self.assertIn("try_put_many_full_slots_from_ptr_array_nonempty", source)
                signature_start = source.index("try_put_many_full_slots_from_ptr_array_nonempty")
                signature = source[signature_start : source.index("{", signature_start)]
                body = _rust_function_body(source, "try_put_many_full_slots_from_ptr_array_nonempty")

                self.assertIn("sources: *const usize", signature)
                self.assertIn("let mut sources_ptr = sources;", body)
                self.assertIn("sources_ptr.read() as *const u8", body)
                self.assertIn("sources_ptr = sources_ptr.add(1);", body)
                self.assertIn("slot.len.store(slot_size as u32, Ordering::Relaxed);", body)
                self.assertIn(f"let mut publish_sequence = {publish_init};", body)
                self.assertIn("slot.sequence.store(publish_sequence, Ordering::Release);", body)

    def test_full_slot_pointer_array_batch_send_collapses_repeated_prefix(
        self,
    ) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(
                    source,
                    "try_put_many_full_slots_from_ptr_array_nonempty",
                )

                self.assertIn("let first_source = sources_ptr.read() as *const u8;", body)
                self.assertIn("let mut prefix_count = 1;", body)
                self.assertIn("sources_ptr.add(prefix_count).read() as *const u8", body)
                self.assertIn("copy_repeated_full_slot_records_into_slots(", body)
                self.assertIn("sources_ptr = sources_ptr.add(prefix_count);", body)
                if path == "ring.rs":
                    prefix_branch = _rust_blocks_after_marker(
                        body,
                        "if prefix_count > 1",
                    )[0]

                    self.assertIn("publish_claimed_full_slots(", prefix_branch)
                    self.assertIn("publish_sequence += prefix_count as u64;", prefix_branch)
                    self.assertIn(
                        "index = ring_index(pos + prefix_count as u64, capacity, capacity_mask);",
                        prefix_branch,
                    )
                    self.assertNotIn("for _ in 0..prefix_count", prefix_branch)
                else:
                    prefix_branch = _rust_blocks_after_marker(
                        body,
                        "if prefix_count > 1",
                    )[0]
                    compact_prefix_branch = " ".join(prefix_branch.split())

                    self.assertIn("publish_claimed_full_slots(", prefix_branch)
                    self.assertIn("publish_sequence += prefix_count as u64;", prefix_branch)
                    self.assertIn(
                        "index = ring_index(enqueue_pos + prefix_count as u64, capacity, capacity_mask);",
                        compact_prefix_branch,
                    )
                    self.assertNotIn("current += ", prefix_branch)
                    self.assertNotIn("for _ in 0..prefix_count", prefix_branch)

    def test_full_slot_pointer_array_batch_send_reuses_prefix_probe_for_first_unique(
        self,
    ) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(
                    source,
                    "try_put_many_full_slots_from_ptr_array_nonempty",
                )

                self.assertIn("std::ptr::copy_nonoverlapping(", body)
                self.assertIn("first_source,", body)
                self.assertIn("sources_ptr = sources_ptr.add(1);", body)
                self.assertIn("copied = 1;", body)

    def test_fixed_pointer_array_copy_helpers_collapse_repeated_prefix(
        self,
    ) -> None:
        cases = {
            "ring.rs": (
                "copy_fixed_records_from_ptr_array",
                "copy_repeated_fixed_records_into_slots(",
            ),
            "fixed_spsc_ring.rs": (
                "copy_records_from_ptr_array",
                "copy_repeated_record_into_ring(",
            ),
        }
        for path, (name, helper) in cases.items():
            with self.subTest(path=path, name=name):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, name)

                self.assertIn("let first_source = sources_ptr.read() as *const u8;", body)
                self.assertIn("let mut prefix_count = 1;", body)
                self.assertIn("sources_ptr.add(prefix_count).read() as *const u8", body)
                self.assertIn(helper, body)
                self.assertIn("sources_ptr = sources_ptr.add(prefix_count);", body)
                self.assertIn("if prefix_count == count {", body)
                self.assertIn("return;", body)
                self.assertIn(
                    "index = ring_index(start_pos + prefix_count as u64, capacity, capacity_mask);",
                    body,
                )
                self.assertNotIn("for _ in 0..prefix_count", body)

    def test_fixed_pointer_array_copy_helpers_reuse_prefix_probe_for_first_unique(
        self,
    ) -> None:
        for path, name in {
            "ring.rs": "copy_fixed_records_from_ptr_array",
            "fixed_spsc_ring.rs": "copy_records_from_ptr_array",
        }.items():
            with self.subTest(path=path, name=name):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, name)

                self.assertIn("std::ptr::copy_nonoverlapping(", body)
                self.assertIn("first_source,", body)
                self.assertIn("sources_ptr = sources_ptr.add(1);", body)
                self.assertIn("copied = 1;", body)

    def test_spsc_direct_batch_put_advances_source_pointer_cursor(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        body = _rust_function_body(source, "try_put_many_from_ptr_nonempty")

        self.assertIn("let mut source_ptr = source;", body)
        self.assertIn("source_ptr", body)
        self.assertIn("source_ptr = source_ptr.add(payload_size);", body)
        self.assertNotIn("let mut source_offset = 0;", body)
        self.assertNotIn("source.add(source_offset)", body)
        self.assertNotIn("source_offset += payload_size;", body)
        self.assertNotIn("source.add(offset * payload_size)", body)

    def test_spsc_direct_batch_put_caches_payload_base_pointer(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        body = _rust_function_body(source, "try_put_many_from_ptr_nonempty")

        self.assertIn("let payload_base = base.add(payload_offset);", body)
        self.assertIn("payload_base.add(index * slot_size)", body)
        self.assertNotIn(
            "payload_ptr_from_parts(base, payload_offset, slot_size, index)",
            body,
        )

    def test_spsc_direct_batch_put_delays_payload_base_until_copy_branch(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        body = _rust_function_body(source, "try_put_many_from_ptr_nonempty")

        zero_branch = body.index("if payload_size == 0")
        before_branches = body[:zero_branch]
        non_empty_copy_branch = body[body.index("} else {", zero_branch) :]

        self.assertNotIn("let payload_base = base.add(payload_offset);", before_branches)
        self.assertIn("let payload_offset = self.layout.payload_offset;", non_empty_copy_branch)
        self.assertIn("let payload_base = base.add(payload_offset);", non_empty_copy_branch)

    def test_spsc_variable_batch_put_delays_payload_offset_until_copy_branch(
        self,
    ) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                zero_branch = body.index("if payload_size == 0")
                before_branches = body[:zero_branch]
                non_empty_copy_branch = body[body.index("} else {", zero_branch) :]

                self.assertNotIn("let payload_offset = self.layout.payload_offset;", before_branches)
                self.assertNotIn("let payload_base = base.add(payload_offset);", before_branches)
                self.assertIn(
                    "let payload_offset = self.layout.payload_offset;",
                    non_empty_copy_branch,
                )
                self.assertIn("let payload_base = base.add(payload_offset);", non_empty_copy_branch)

    def test_u64_length_writers_advance_length_pointer_cursors(self) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_get_many_into_ptr_with_u64_lengths")

                self.assertIn("let mut lengths_ptr = lengths as *mut u8;", body)
                self.assertIn(
                    "std::ptr::write_unaligned(lengths_ptr as *mut u64, len as u64);",
                    body,
                )
                self.assertIn("lengths_ptr = lengths_ptr.add(size_of::<u64>());", body)
                self.assertNotIn("let mut lengths_offset = 0;", body)
                self.assertNotIn("(lengths as *mut u8).add(lengths_offset)", body)
                self.assertNotIn("lengths_offset += length_stride;", body)
                self.assertNotIn("offset * std::mem::size_of::<u64>()", body)

    def test_usize_length_writers_advance_length_pointer_cursors(self) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_get_many_into_ptr_with_lengths")

                self.assertIn("let mut lengths_ptr = lengths;", body)
                self.assertIn("lengths_ptr.write(len);", body)
                self.assertIn("lengths_ptr = lengths_ptr.add(1);", body)
                self.assertNotIn("lengths.add(offset).write(len)", body)

    def test_variable_length_receive_loops_inline_length_writes(self) -> None:
        start_pos_by_path = {
            "ring.rs": "pos",
            "spsc_ring.rs": "dequeue_pos",
        }
        direct_methods = (
            (
                "try_get_many_into_ptr_with_lengths",
                "lengths_ptr.write(len);",
                "lengths_ptr = lengths_ptr.add(1);",
            ),
            (
                "try_get_many_into_ptr_with_u64_lengths",
                "std::ptr::write_unaligned(lengths_ptr as *mut u64, len as u64);",
                "lengths_ptr = lengths_ptr.add(size_of::<u64>());",
            ),
        )
        for path, start_pos in start_pos_by_path.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                self.assertNotIn("fn try_get_many_into_ptr_with_length_writer", source)

                for name, write_marker, advance_marker in direct_methods:
                    with self.subTest(path=path, name=name):
                        body = _rust_function_body(source, name)

                        self.assertNotIn("try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths", body)
                        self.assertNotIn("|len|", body)
                        self.assertNotIn("|_, len|", body)
                        self.assertIn(write_marker, body)
                        self.assertIn(advance_marker, body)
                        self.assertIn(
                            "std::ptr::copy_nonoverlapping(payload, target_ptr, len);",
                            body,
                        )
                        self.assertIn(
                            "slot.sequence.store(release_sequence, Ordering::Release);",
                            body,
                        )
                        if path == "spsc_ring.rs":
                            self.assertIn(
                                f"let next_pos = {start_pos} + claim_count as u64;",
                                body,
                            )
                        else:
                            self.assertIn("let next_pos = expected_sequence - 1;", body)
                        self.assertNotIn(f"let mut current = {start_pos};", body)
                        self.assertNotIn("current += 1;", body)
                        self.assertNotIn("let next_pos = current;", body)
                        self.assertNotIn(f"let current = {start_pos} + offset as u64", body)
                        self.assertNotIn("for offset in 0..claim_count", body)

    def test_shared_fixed_receive_release_loops_advance_current_cursors(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let next_pos = expected_sequence - 1;", body)
                self.assertNotIn("let next_pos = current;", body)
                self.assertNotIn("let mut current = pos;", body)
                self.assertNotIn("current += 1;", body)
                self.assertNotIn("let current = pos + offset as u64;", body)
                self.assertNotIn("for offset in 0..claim_count", body)

    def test_spsc_receive_release_loops_derive_next_pos_once(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let next_pos = dequeue_pos + claim_count as u64;", body)
                self.assertNotIn("let next_pos = current;", body)
                self.assertNotIn("let mut current = dequeue_pos;", body)
                self.assertNotIn("current += 1;", body)
                self.assertNotIn("let current = dequeue_pos + offset as u64;", body)

    def test_spsc_checked_receive_branches_advance_index_cursors_without_current(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                self.assertIn(
                    "let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);",
                    body,
                )
                checked_branch = _rust_blocks_after_marker(body, "if check_payload_size")[0]

                self.assertIn(
                    "let mut index = ring_index(dequeue_pos, capacity, capacity_mask);",
                    checked_branch,
                )
                self.assertIn(
                    "index = advance_ring_index(index, capacity_usize);",
                    checked_branch,
                )
                self.assertNotIn("let mut current = dequeue_pos;", checked_branch)
                self.assertNotIn("current += 1;", checked_branch)
                self.assertNotIn("let current = dequeue_pos + count as u64;", checked_branch)

    def test_spsc_batch_send_next_positions_derive_from_claim_count(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_array_nonempty",
            "try_put_many_from_payloads_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let next_pos = enqueue_pos + claim_count as u64;", body)
                self.assertNotIn("let next_pos = current;", body)
                self.assertNotIn("let mut current = enqueue_pos;", body)
                self.assertNotIn("current += ", body)

    def test_spsc_batch_receive_next_positions_derive_from_claim_count(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let next_pos = dequeue_pos + claim_count as u64;", body)
                self.assertNotIn("let next_pos = current;", body)

    def test_claimed_message_release_loops_derive_next_pos_once(self) -> None:
        cases = (
            (
                "spsc_ring.rs",
                "impl SpscClaimedMessages",
                "impl Drop for SpscClaimedMessages",
            ),
        )
        for path, start_marker, end_marker in cases:
            with self.subTest(path=path, impl=start_marker):
                source = (ROOT / "src" / path).read_text()
                start = source.index(start_marker)
                end = source.index(end_marker, start)
                impl_body = source[start:end]

                self.assertIn("let next_pos = self.pos + self.count as u64;", impl_body)
                self.assertNotIn("let next_pos = current;", impl_body)
                self.assertNotIn("let mut current = self.pos;", impl_body)
                self.assertNotIn("current += 1;", impl_body)
                self.assertNotIn("let current = self.pos + offset as u64;", impl_body)

    def test_shared_batch_send_publish_loops_advance_current_cursors(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_array_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let mut current = pos;", body)
                self.assertIn("current += 1;", body)
                self.assertNotIn("let current = pos + offset as u64;", body)

    def test_shared_batch_send_claim_scans_advance_current_cursors(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_array_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let mut current = pos;", body)
                self.assertIn("current += 1;", body)
                self.assertNotIn("let current = pos + claim_count as u64;", body)

    def test_shared_batch_receive_claim_scans_derive_next_pos_from_expected_sequence(
        self,
    ) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
            "try_get_many_claim_nonempty",
            "try_get_many_fixed_claim_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let mut expected_sequence = pos + 1;", body)
                self.assertIn("expected_sequence += 1;", body)
                self.assertIn("let next_pos = expected_sequence - 1;", body)
                self.assertNotIn("let next_pos = current;", body)
                self.assertNotIn("let mut current = pos;", body)
                self.assertNotIn("current += 1;", body)
                self.assertNotIn("let current = pos + claim_count as u64;", body)

    def test_shared_receive_claim_scans_advance_expected_sequence_cursors(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
            "try_get_many_claim_nonempty",
            "try_get_many_fixed_claim_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let mut expected_sequence = pos + 1;", body)
                self.assertIn(
                    "let diff = seq as i64 - expected_sequence as i64;",
                    body,
                )
                self.assertIn("expected_sequence += 1;", body)
                self.assertNotIn("seq as i64 - (current + 1) as i64", body)

    def test_batch_claim_and_prescan_loops_advance_index_cursors(self) -> None:
        shared_source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_array_nonempty",
        ):
            with self.subTest(path="ring.rs", name=name):
                body = _rust_function_body(shared_source, name)
                scan = body[
                    body.index("let mut claim_count = 0;") : body.index(
                        "\n\n                if claim_count == 0"
                    )
                ]

                self.assertIn(
                    "let mut index = ring_index(pos, capacity, capacity_mask);",
                    scan,
                )
                self.assertIn("let slot = &*slots_base.add(index);", scan)
                self.assertIn(
                    "index = advance_ring_index(index, capacity_usize);",
                    scan,
                )
                self.assertNotIn(
                    "let index = ring_index(current, capacity, capacity_mask);",
                    scan,
                )

        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
            "try_get_many_claim_nonempty",
            "try_get_many_fixed_claim_nonempty",
        ):
            with self.subTest(path="ring.rs", name=name):
                body = _rust_function_body(shared_source, name)
                scan = body[
                    body.index("let mut claim_count = 0;") : body.index(
                        "\n\n                if claim_count == 0"
                    )
                ]

                self.assertIn(
                    "let mut index = ring_index(pos, capacity, capacity_mask);",
                    scan,
                )
                self.assertIn("let slot = &*slots_base.add(index);", scan)
                self.assertIn(
                    "index = advance_ring_index(index, capacity_usize);",
                    scan,
                )
                self.assertNotIn(
                    "let index = ring_index(current, capacity, capacity_mask);",
                    scan,
                )

        spsc_source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
        ):
            with self.subTest(path="spsc_ring.rs", name=name):
                body = _rust_function_body(spsc_source, name)
                self.assertIn(
                    "let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);",
                    body,
                )
                checked_branch = _rust_blocks_after_marker(body, "if check_payload_size")[0]

                self.assertIn(
                    "let mut index = ring_index(dequeue_pos, capacity, capacity_mask);",
                    checked_branch,
                )
                self.assertIn(
                    "let slot = &*slots_base.add(index);",
                    checked_branch,
                )
                self.assertIn(
                    "index = advance_ring_index(index, capacity_usize);",
                    checked_branch,
                )
                self.assertNotIn(
                    "let index = ring_index(current, capacity, capacity_mask);",
                    checked_branch,
                )

    def test_shared_batch_cas_reuses_current_next_positions(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_array_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let next_pos = current;", body)
                self.assertNotIn("pos + claim_count as u64", body)

    def test_shared_receive_batch_cas_uses_expected_sequence_next_positions(
        self,
    ) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
            "try_get_many_claim_nonempty",
            "try_get_many_fixed_claim_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let next_pos = expected_sequence - 1;", body)
                self.assertNotIn("let next_pos = current;", body)
                self.assertNotIn("pos + claim_count as u64", body)

    def test_receive_release_loops_advance_release_sequence_cursors(self) -> None:
        cases = {
            "ring.rs": (
                ("try_get_many_into_ptr_nonempty", "pos + capacity"),
                ("try_get_many_into_ptr_with_lengths", "pos + capacity"),
                ("try_get_many_into_ptr_with_u64_lengths", "pos + capacity"),
            ),
            "spsc_ring.rs": (
                ("try_get_many_into_ptr_nonempty", "dequeue_pos + capacity"),
                ("try_get_many_into_ptr_with_lengths", "dequeue_pos + capacity"),
                ("try_get_many_into_ptr_with_u64_lengths", "dequeue_pos + capacity"),
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, init in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn(f"let mut release_sequence = {init};", body)
                    self.assertIn(
                        "slot.sequence.store(release_sequence, Ordering::Release);",
                        body,
                    )
                    self.assertIn("release_sequence += 1;", body)
                    self.assertNotIn(
                        "slot.sequence.store(current + capacity, Ordering::Release);",
                        body,
                    )

        impl_cases = ()
        for path, impl_name, init in impl_cases:
            source = (ROOT / "src" / path).read_text()
            start = source.index(f"impl {impl_name}")
            end = source.index(f"impl Drop for {impl_name}", start)
            impl_body = source[start:end]

            with self.subTest(path=path, name=impl_name):
                self.assertIn(f"let mut release_sequence = {init};", impl_body)
                self.assertIn(
                    "slot.sequence.store(release_sequence, Ordering::Release);",
                    impl_body,
                )
                self.assertIn("release_sequence += 1;", impl_body)
                self.assertNotIn(
                    "store(current + self.ptrs.capacity, Ordering::Release)",
                    impl_body,
                )

    def test_send_publish_loops_advance_publish_sequence_cursors(self) -> None:
        cases = {
            "ring.rs": (
                ("try_put_many_from_ptr_nonempty", "pos + 1"),
                ("try_put_many_from_payloads_nonempty", "pos + 1"),
                ("try_put_many_repeated_from_ptr_nonempty", "pos + 1"),
            ),
            "spsc_ring.rs": (
                ("try_put_many_from_ptr_nonempty", "enqueue_pos + 1"),
                ("try_put_many_repeated_from_ptr_nonempty", "enqueue_pos + 1"),
                ("try_put_many_from_payloads_nonempty", "enqueue_pos + 1"),
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, init in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn(f"let mut publish_sequence = {init};", body)
                    self.assertIn(
                        "slot.sequence.store(publish_sequence, Ordering::Release);",
                        body,
                    )
                    self.assertIn("publish_sequence += 1;", body)
                    self.assertNotIn(
                        "slot.sequence.store(current + 1, Ordering::Release);",
                        body,
                    )

    def test_batch_publish_release_loops_advance_index_cursors(self) -> None:
        layout_source = (ROOT / "src" / "layout.rs").read_text()
        self.assertIn("pub(crate) fn advance_ring_index", layout_source)

        publish_cases = {
            "ring.rs": (
                ("try_put_many_from_ptr_nonempty", "pos + 1", "pos"),
                ("try_put_many_from_payloads_nonempty", "pos + 1", "pos"),
                ("try_put_many_repeated_from_ptr_nonempty", "pos + 1", "pos"),
            ),
            "spsc_ring.rs": (
                ("try_put_many_from_ptr_nonempty", "enqueue_pos + 1", "enqueue_pos"),
                ("try_put_many_repeated_from_ptr_nonempty", "enqueue_pos + 1", "enqueue_pos"),
                ("try_put_many_from_payloads_nonempty", "enqueue_pos + 1", "enqueue_pos"),
            ),
        }
        for path, names in publish_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, init, start_pos in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    section = body[body.index(f"let mut publish_sequence = {init};") :]

                    self.assertIn(
                        f"let mut index = ring_index({start_pos}, capacity, capacity_mask);",
                        section,
                    )
                    self.assertIn(
                        "index = advance_ring_index(index, capacity_usize);",
                        section,
                    )
                    self.assertNotIn(
                        "let index = ring_index(current, capacity, capacity_mask);",
                        section,
                    )

        release_cases = {
            "ring.rs": (
                ("try_get_many_into_ptr_nonempty", "pos + capacity", "pos"),
                ("try_get_many_into_ptr_with_lengths", "pos + capacity", "pos"),
                ("try_get_many_into_ptr_with_u64_lengths", "pos + capacity", "pos"),
            ),
            "spsc_ring.rs": (
                ("try_get_many_into_ptr_nonempty", "dequeue_pos + capacity", "dequeue_pos"),
                (
                    "try_get_many_into_ptr_with_lengths",
                    "dequeue_pos + capacity",
                    "dequeue_pos",
                ),
                (
                    "try_get_many_into_ptr_with_u64_lengths",
                    "dequeue_pos + capacity",
                    "dequeue_pos",
                ),
            ),
        }
        for path, names in release_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, init, start_pos in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    section = body[body.index(f"let mut release_sequence = {init};") :]

                    self.assertIn(
                        f"let mut index = ring_index({start_pos}, capacity, capacity_mask);",
                        section,
                    )
                    self.assertIn(
                        "index = advance_ring_index(index, capacity_usize);",
                        section,
                    )
                    self.assertNotIn(
                        "let index = ring_index(current, capacity, capacity_mask);",
                        section,
                    )

        impl_cases = ()
        for path, impl_name in impl_cases:
            source = (ROOT / "src" / path).read_text()
            start = source.index(f"impl {impl_name}")
            end = source.index(f"impl Drop for {impl_name}", start)
            impl_body = source[start:end]
            section = impl_body[
                impl_body.index("let mut release_sequence = self.pos + self.ptrs.capacity;") :
            ]

            with self.subTest(path=path, name=impl_name):
                self.assertIn("let capacity = self.ptrs.capacity as usize;", section)
                self.assertIn(
                    "let mut index = ring_index(self.pos, self.ptrs.capacity, self.ptrs.capacity_mask);",
                    section,
                )
                self.assertIn("index = advance_ring_index(index, capacity);", section)
                self.assertNotIn(
                    "let index = ring_index(current, self.ptrs.capacity, self.ptrs.capacity_mask);",
                    section,
                )

    def test_batch_payload_array_send_loops_advance_payload_pointer_cursors(self) -> None:
        cases = {
            "ring.rs": ("try_put_many_from_payloads_nonempty",),
            "spsc_ring.rs": ("try_put_many_from_payloads_nonempty",),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let mut payloads_ptr = payloads;", body)
                    self.assertIn("let payload = payloads_ptr.read();", body)
                    self.assertIn("payloads_ptr = payloads_ptr.add(1);", body)
                    self.assertIn("let payload_base = base.add(payload_offset);", body)
                    self.assertIn("payload_base.add(index * slot_size)", body)
                    self.assertNotIn("payloads.add(offset).read()", body)
                    self.assertNotIn(
                        "payload_ptr_from_parts(base, payload_offset, slot_size, index)",
                        body,
                    )

    def test_batch_payload_array_send_delays_payload_offset_until_copy_setup(
        self,
    ) -> None:
        cases = {
            "ring.rs": (
                "try_put_many_from_payloads_nonempty",
                ".compare_exchange_weak(pos, next_pos",
            ),
            "spsc_ring.rs": (
                "try_put_many_from_payloads_nonempty",
                "if available == 0",
            ),
        }
        for path, (name, ready_marker) in cases.items():
            with self.subTest(path=path, name=name):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, name)

                ready_index = body.index(ready_marker)
                before_ready = body[:ready_index]

                self.assertNotIn("let payload_offset = self.layout.payload_offset;", before_ready)
                self.assertNotIn("let payload_base = base.add(payload_offset);", before_ready)

                setup_index = body.index(
                    "let payload_offset = self.layout.payload_offset;",
                    ready_index,
                )
                copy_setup = body[setup_index : body.index("let mut payloads_ptr = payloads;", setup_index)]

                self.assertIn("let payload_offset = self.layout.payload_offset;", copy_setup)
                self.assertIn("let payload_base = base.add(payload_offset);", copy_setup)

    def test_shared_fixed_batch_publish_uses_unrolled_sequence_helper(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()

        self.assertIn("#[inline(always)]\nunsafe fn publish_claimed_sequences", source)
        helper = _rust_function_body(source, "publish_claimed_sequences")
        self.assertIn("debug_assert_ne!(count, 0);", helper)
        self.assertIn("let mut publish_sequence = start_pos + 1;", helper)
        self.assertIn(
            "let mut index = ring_index(start_pos, capacity, capacity_mask);",
            helper,
        )
        self.assertIn("let mut published = 0;", helper)
        self.assertIn("while count - published >= 4", helper)
        self.assertIn("published += 4;", helper)
        self.assertIn("while published < count", helper)
        self.assertGreaterEqual(
            helper.count("slot.sequence.store(publish_sequence, Ordering::Release);"),
            2,
        )
        self.assertIn("publish_sequence += 1;", helper)
        self.assertIn("index = advance_ring_index(index, capacity_usize);", helper)

        for name in (
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_array_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                publish_section = body[
                    : body.index("return TryPutMany::Stored(claim_count);")
                ]
                compact_publish_section = " ".join(publish_section.split())

                self.assertIn("publish_claimed_sequences(", publish_section)
                self.assertIn(
                    "slots_base, pos, capacity_usize, capacity, capacity_mask, claim_count",
                    compact_publish_section,
                )
                self.assertNotIn("let mut publish_sequence = pos + 1;", publish_section)
                self.assertNotIn("for _ in 0..claim_count", publish_section)

    def test_shared_full_slot_batch_publish_uses_unrolled_len_sequence_helper(
        self,
    ) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()

        self.assertIn("#[inline(always)]\nunsafe fn publish_claimed_full_slots", source)
        helper = _rust_function_body(source, "publish_claimed_full_slots")
        self.assertIn("slot_len: u32,", source)
        self.assertIn("debug_assert_ne!(count, 0);", helper)
        self.assertIn("let mut publish_sequence = start_pos + 1;", helper)
        self.assertIn(
            "let mut index = ring_index(start_pos, capacity, capacity_mask);",
            helper,
        )
        self.assertIn("let mut published = 0;", helper)
        self.assertIn("while count - published >= 4", helper)
        self.assertIn("published += 4;", helper)
        self.assertIn("while published < count", helper)
        self.assertGreaterEqual(
            helper.count("slot.len.store(slot_len, Ordering::Relaxed);"),
            2,
        )
        self.assertGreaterEqual(
            helper.count("slot.sequence.store(publish_sequence, Ordering::Release);"),
            2,
        )
        self.assertIn("publish_sequence += 1;", helper)
        self.assertIn("index = advance_ring_index(index, capacity_usize);", helper)

        for name in (
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                publish_section = body[
                    : body.index("return TryPutMany::Stored(claim_count);")
                ]
                compact_publish_section = " ".join(publish_section.split())

                self.assertIn("publish_claimed_full_slots(", publish_section)
                self.assertIn(
                    "slots_base, pos, capacity_usize, capacity, capacity_mask, slot_size as u32, claim_count",
                    compact_publish_section,
                )
                self.assertNotIn("let mut publish_sequence = pos + 1;", publish_section)
                self.assertNotIn("for _ in 0..claim_count", publish_section)

        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
        ):
            with self.subTest(zero_len=name):
                body = _rust_function_body(source, name)
                zero_branch = _rust_blocks_after_marker(
                    body,
                    "if payload_size == 0",
                )[0]
                compact_zero_branch = " ".join(zero_branch.split())

                self.assertIn("publish_claimed_full_slots(", zero_branch)
                self.assertIn(
                    "slots_base, pos, capacity_usize, capacity, capacity_mask, payload_size as u32, claim_count",
                    compact_zero_branch,
                )
                self.assertNotIn("let mut publish_sequence = pos + 1;", zero_branch)
                self.assertNotIn("for _ in 0..claim_count", zero_branch)

    def test_spsc_full_slot_batch_publish_uses_unrolled_len_sequence_helper(
        self,
    ) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()

        self.assertIn("#[inline(always)]\nunsafe fn publish_claimed_full_slots", source)
        helper = _rust_function_body(source, "publish_claimed_full_slots")
        self.assertIn("slot_len: u32,", source)
        self.assertIn("debug_assert_ne!(count, 0);", helper)
        self.assertIn("let mut publish_sequence = start_pos + 1;", helper)
        self.assertIn(
            "let mut index = ring_index(start_pos, capacity, capacity_mask);",
            helper,
        )
        self.assertIn("let mut published = 0;", helper)
        self.assertIn("while count - published >= 4", helper)
        self.assertIn("published += 4;", helper)
        self.assertIn("while published < count", helper)
        self.assertGreaterEqual(
            helper.count("slot.len.store(slot_len, Ordering::Relaxed);"),
            2,
        )
        self.assertGreaterEqual(
            helper.count("slot.sequence.store(publish_sequence, Ordering::Release);"),
            2,
        )
        self.assertIn("publish_sequence += 1;", helper)
        self.assertIn("index = advance_ring_index(index, capacity_usize);", helper)

        for name in (
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                publish_section = body[
                    : body.index("let next_pos = enqueue_pos + claim_count as u64;")
                ]
                compact_publish_section = " ".join(publish_section.split())

                self.assertIn("publish_claimed_full_slots(", publish_section)
                self.assertIn(
                    "slots_base, enqueue_pos, capacity_usize, capacity, capacity_mask, slot_size as u32, claim_count",
                    compact_publish_section,
                )
                self.assertNotIn("let mut publish_sequence = enqueue_pos + 1;", publish_section)
                self.assertNotIn("for _ in 0..claim_count", publish_section)

        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
        ):
            with self.subTest(zero_len=name):
                body = _rust_function_body(source, name)
                zero_branch = _rust_blocks_after_marker(
                    body,
                    "if payload_size == 0",
                )[0]
                compact_zero_branch = " ".join(zero_branch.split())

                self.assertIn("publish_claimed_full_slots(", zero_branch)
                self.assertIn(
                    "slots_base, enqueue_pos, capacity_usize, capacity, capacity_mask, payload_size as u32, claim_count",
                    compact_zero_branch,
                )
                self.assertNotIn("let mut publish_sequence = enqueue_pos + 1;", zero_branch)
                self.assertNotIn("for _ in 0..claim_count", zero_branch)

    def test_shared_fixed_receive_release_uses_unrolled_sequence_helper(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()

        self.assertIn("#[inline(always)]\nunsafe fn release_claimed_sequences", source)
        helper = _rust_function_body(source, "release_claimed_sequences")
        self.assertIn("debug_assert_ne!(count, 0);", helper)
        self.assertIn("let mut release_sequence = start_pos + capacity;", helper)
        self.assertIn(
            "let mut index = ring_index(start_pos, capacity, capacity_mask);",
            helper,
        )
        self.assertIn("let mut released = 0;", helper)
        self.assertIn("while count - released >= 4", helper)
        self.assertIn("released += 4;", helper)
        self.assertIn("while released < count", helper)
        self.assertGreaterEqual(
            helper.count("slot.sequence.store(release_sequence, Ordering::Release);"),
            2,
        )
        self.assertIn("release_sequence += 1;", helper)
        self.assertIn("index = advance_ring_index(index, capacity_usize);", helper)

        for name in (
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                release_section = body[
                    : body.index("return TryGetManyFixedInto::Loaded(claim_count);")
                ]
                compact_release_section = " ".join(release_section.split())

                self.assertIn("release_claimed_sequences(", release_section)
                self.assertIn(
                    "slots_base, pos, capacity_usize, capacity, capacity_mask, claim_count",
                    compact_release_section,
                )
                self.assertNotIn("let mut release_sequence = pos + capacity;", release_section)
                self.assertNotIn("for _ in 0..claim_count", release_section)

    def test_shared_claimed_batch_release_uses_unrolled_sequence_helper(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()

        for impl_name in ("ClaimedMessages", "FixedClaimedMessages"):
            with self.subTest(impl_name=impl_name):
                start = source.index(f"impl {impl_name}")
                end = source.index(f"impl Drop for {impl_name}", start)
                impl_body = source[start:end]
                release_body = _rust_function_body(impl_body, "release")
                compact_release_body = " ".join(release_body.split())

                self.assertIn("if self.count != 0", release_body)
                self.assertIn("let capacity = self.ptrs.capacity as usize;", release_body)
                self.assertIn("release_claimed_sequences(", release_body)
                self.assertIn(
                    "self.ptrs.slots_base as *mut SlotMeta, self.pos, capacity, self.ptrs.capacity, self.ptrs.capacity_mask, self.count",
                    compact_release_body,
                )
                self.assertNotIn(
                    "let mut release_sequence = self.pos + self.ptrs.capacity;",
                    release_body,
                )
                self.assertNotIn("for _ in 0..self.count", release_body)

    def test_spsc_fixed_receive_release_uses_unrolled_sequence_helper(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()

        self.assertIn("#[inline(always)]\nunsafe fn release_claimed_sequences", source)
        helper = _rust_function_body(source, "release_claimed_sequences")
        self.assertIn("debug_assert_ne!(count, 0);", helper)
        self.assertIn("let mut release_sequence = start_pos + capacity;", helper)
        self.assertIn(
            "let mut index = ring_index(start_pos, capacity, capacity_mask);",
            helper,
        )
        self.assertIn("let mut released = 0;", helper)
        self.assertIn("while count - released >= 4", helper)
        self.assertIn("released += 4;", helper)
        self.assertIn("while released < count", helper)
        self.assertGreaterEqual(
            helper.count("slot.sequence.store(release_sequence, Ordering::Release);"),
            2,
        )

        for name in (
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                release_section = body[
                    : body.index("let next_pos = dequeue_pos + claim_count as u64;")
                ]
                compact_release_section = " ".join(release_section.split())

                self.assertIn("release_claimed_sequences(", release_section)
                self.assertIn(
                    "slots_base, dequeue_pos, capacity_usize, capacity, capacity_mask, claim_count",
                    compact_release_section,
                )
                self.assertNotIn(
                    "let mut release_sequence = dequeue_pos + capacity;",
                    release_section,
                )
                self.assertNotIn("for _ in 0..claim_count", release_section)

        fixed_body = _rust_function_body(
            source,
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
        )
        self.assertIn("copy_packed_records_from_slots_unchecked(", fixed_body)
        self.assertNotIn("let mut target_ptr = target;", fixed_body)

    def test_spsc_claimed_batch_release_uses_unrolled_sequence_helper(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        start = source.index("impl SpscClaimedMessages")
        end = source.index("impl Drop for SpscClaimedMessages", start)
        impl_body = source[start:end]
        release_body = _rust_function_body(impl_body, "release")
        compact_release_body = " ".join(release_body.split())

        self.assertIn("if self.count != 0", release_body)
        self.assertIn("let capacity = self.ptrs.capacity as usize;", release_body)
        self.assertIn("release_claimed_sequences(", release_body)
        self.assertIn(
            "self.ptrs.slots_base as *mut SlotMeta, self.pos, capacity, self.ptrs.capacity, self.ptrs.capacity_mask, self.count",
            compact_release_body,
        )
        self.assertNotIn("let mut release_sequence = self.pos + self.ptrs.capacity;", release_body)
        self.assertNotIn("for _ in 0..self.count", release_body)

    def test_batch_payload_array_send_loops_trust_prevalidated_lengths(self) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_put_many_from_payloads_nonempty")

                self.assertIn("if payload.len > 0 {", body)
                self.assertIn(
                    "slot.len.store(payload.len as u32, Ordering::Relaxed);",
                    body,
                )
                self.assertNotIn("assert!(payload.len <= slot_size", body)
                self.assertNotIn('"payload exceeds slot_size"', body)

    def test_spsc_batch_send_publish_loops_do_not_advance_current_cursors(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_array_nonempty",
            "try_put_many_from_payloads_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertNotIn("let mut current = enqueue_pos;", body)
                self.assertNotIn("current += ", body)
                self.assertNotIn("let current = enqueue_pos + offset as u64;", body)

    def test_pointer_array_copy_helpers_advance_source_pointer_cursors(self) -> None:
        cases = {
            "ring.rs": "copy_fixed_records_from_ptr_array",
            "fixed_spsc_ring.rs": "copy_records_from_ptr_array",
        }
        for path, name in cases.items():
            with self.subTest(path=path, name=name):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, name)

                self.assertIn("let mut sources_ptr = sources;", body)
                self.assertIn("sources_ptr.read() as *const u8", body)
                self.assertIn("sources_ptr = sources_ptr.add(1);", body)
                self.assertNotIn("sources.add(offset).read()", body)

    def test_fixed_spsc_pointer_array_copy_helper_advances_index_cursor(
        self,
    ) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        body = _rust_function_body(source, "copy_records_from_ptr_array")

        self.assertIn("let capacity_usize = layout.capacity;", body)
        self.assertIn(
            "let mut index = ring_index(start_pos, capacity, capacity_mask);",
            body,
        )
        self.assertIn("index = advance_ring_index(index, capacity_usize);", body)
        self.assertNotIn("let mut current = start_pos;", body)
        self.assertNotIn("let index = ring_index(current, capacity, capacity_mask);", body)
        self.assertNotIn("current += 1;", body)
        self.assertNotIn("ring_index(start_pos + offset as u64", body)

    def test_fixed_spsc_pointer_array_copy_helper_unrolls_remainder_loop(
        self,
    ) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        body = _rust_function_body(source, "copy_records_from_ptr_array")

        self.assertIn("while copied + 4 <= count", body)
        self.assertIn("let source0 = sources_ptr.read() as *const u8;", body)
        self.assertIn("let source3 = sources_ptr.add(3).read() as *const u8;", body)
        self.assertIn("sources_ptr = sources_ptr.add(4);", body)
        self.assertIn("copied += 4;", body)
        self.assertIn("while copied < count", body)
        self.assertNotIn("for _ in copied..count", body)

    def test_shared_ring_fixed_pointer_array_copy_helper_unrolls_remainder_loop(
        self,
    ) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        body = _rust_function_body(source, "copy_fixed_records_from_ptr_array")

        self.assertIn("while copied + 4 <= count", body)
        self.assertIn("let source0 = sources_ptr.read() as *const u8;", body)
        self.assertIn("let source3 = sources_ptr.add(3).read() as *const u8;", body)
        self.assertIn("sources_ptr = sources_ptr.add(4);", body)
        self.assertIn("copied += 4;", body)
        self.assertIn("while copied < count", body)
        self.assertNotIn("for _ in copied..count", body)

    def test_shared_ring_full_slot_pointer_array_send_unrolls_remainder_publish(
        self,
    ) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        body = _rust_function_body(
            source,
            "try_put_many_full_slots_from_ptr_array_nonempty",
        )

        self.assertIn("while copied + 4 <= claim_count", body)
        self.assertIn("let source0 = sources_ptr.read() as *const u8;", body)
        self.assertIn("let source3 = sources_ptr.add(3).read() as *const u8;", body)
        self.assertIn("publish_claimed_full_slots(", body)
        self.assertIn("pos + copied as u64", body)
        self.assertIn("publish_sequence += 4;", body)
        self.assertIn("sources_ptr = sources_ptr.add(4);", body)
        self.assertIn("copied += 4;", body)
        self.assertIn("while copied < claim_count", body)
        self.assertNotIn("for _ in copied..claim_count", body)

    def test_spsc_full_slot_pointer_array_send_unrolls_remainder_loop(
        self,
    ) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        body = _rust_function_body(
            source,
            "try_put_many_full_slots_from_ptr_array_nonempty",
        )

        self.assertIn("while copied + 4 <= claim_count", body)
        self.assertIn("let source0 = sources_ptr.read() as *const u8;", body)
        self.assertIn("let source3 = sources_ptr.add(3).read() as *const u8;", body)
        self.assertIn("let slot0 = &*slots_base.add(index);", body)
        self.assertIn("slot3.sequence.store(publish_sequence, Ordering::Release);", body)
        self.assertIn("publish_sequence += 1;", body)
        self.assertIn("sources_ptr = sources_ptr.add(4);", body)
        self.assertNotIn("current += ", body)
        self.assertIn("copied += 4;", body)
        self.assertIn("let next_pos = enqueue_pos + claim_count as u64;", body)
        self.assertIn("while copied < claim_count", body)
        self.assertNotIn("for _ in copied..claim_count", body)

    def test_ring_copy_helpers_advance_index_cursors_without_position_cursors(
        self,
    ) -> None:
        cases = {
            "ring.rs": (
                "copy_packed_records_into_slots",
                "copy_packed_records_from_slots_unchecked",
                "copy_fixed_records_from_ptr_array",
            ),
            "spsc_ring.rs": (
                "copy_packed_records_into_slots",
                "copy_packed_records_from_slots_unchecked",
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let capacity_usize = layout.capacity;", body)
                    self.assertIn(
                        "let mut index = ring_index(start_pos, capacity, capacity_mask);",
                        body,
                    )
                    self.assertIn(
                        "index = advance_ring_index(index, capacity_usize);",
                        body,
                    )
                    self.assertNotIn("let mut current = start_pos;", body)
                    self.assertNotIn(
                        "let index = ring_index(current, capacity, capacity_mask);",
                        body,
                    )
                    self.assertNotIn("current += 1;", body)
                    self.assertNotIn("ring_index(start_pos + offset as u64", body)

    def test_repeated_fill_helpers_advance_target_pointer_cursors(self) -> None:
        cases = {
            "length_buffer.rs": (
                "fill_repeated_u64_lengths",
                "let record_size = size_of::<u64>();",
                "target.add(filled * size_of::<u64>())",
            ),
            "ring.rs": (
                "fill_repeated_records",
                "let mut filled = 1;",
                "target.add(filled * record_size)",
            ),
            "spsc_ring.rs": (
                "fill_repeated_records",
                "let mut filled = 1;",
                "target.add(filled * record_size)",
            ),
            "fixed_spsc_ring.rs": (
                "fill_repeated_records",
                "let mut filled = 1;",
                "target.add(filled * record_size)",
            ),
        }
        for path, (name, cursor_init, old_target_add) in cases.items():
            with self.subTest(path=path, name=name):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, name)

                self.assertIn(cursor_init, body)
                self.assertIn("let mut target_ptr = target.add(record_size);", body)
                self.assertIn("std::ptr::copy_nonoverlapping(target, target_ptr, copy_bytes);", body)
                self.assertIn("target_ptr = target_ptr.add(copy_bytes);", body)
                self.assertNotIn("let mut filled_bytes =", body)
                self.assertNotIn("target.add(filled_bytes)", body)
                self.assertNotIn("filled_bytes += copy_bytes;", body)
                self.assertNotIn(old_target_add, body)

    def test_length_fill_helper_trusts_nonzero_caller_counts(self) -> None:
        source = (ROOT / "src" / "length_buffer.rs").read_text()
        marker = "fn fill_repeated_u64_lengths("
        start = source.index(marker)
        before = source[max(0, start - 80) : start]
        body = _rust_function_body(source, "fill_repeated_u64_lengths")

        self.assertIn("#[inline(always)]", before)
        self.assertIn("debug_assert_ne!(count, 0);", body)
        self.assertNotIn("if count == 0", body)

    def test_index_cursor_copy_helpers_cache_payload_base_pointer(self) -> None:
        cases_by_path = {
            "ring.rs": {
                "copy_packed_records_into_slots": "slot_size",
                "copy_packed_records_from_slots_unchecked": "slot_size",
                "copy_fixed_records_from_ptr_array": "slot_size",
            },
            "spsc_ring.rs": {
                "copy_packed_records_into_slots": "slot_size",
                "copy_packed_records_from_slots_unchecked": "slot_size",
            },
            "fixed_spsc_ring.rs": {
                "copy_records_from_ptr_array": "record_size",
            },
        }
        for path, cases in cases_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for name, stride in cases.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let payload_base = base.add(payload_offset);", body)
                    self.assertIn(f"payload_base.add(index * {stride})", body)
                    self.assertNotIn(
                        f"payload_ptr_from_parts(base, payload_offset, {stride}, index)",
                        body,
                    )

    def test_full_slot_contiguous_copy_helpers_cache_payload_base_pointer(
        self,
    ) -> None:
        cases_by_path = {
            "ring.rs": (
                "copy_full_slot_records_into_slots",
                "copy_full_slot_records_from_slots_unchecked",
            ),
            "spsc_ring.rs": (
                "copy_full_slot_records_into_slots",
                "copy_full_slot_records_from_slots_unchecked",
            ),
        }
        for path, names in cases_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let payload_base = base.add(payload_offset);", body)
                    self.assertIn("payload_base.add(start_index * slot_size)", body)
                    self.assertNotIn(
                        "payload_ptr_from_parts(base, payload_offset, slot_size, start_index)",
                        body,
                    )
                    self.assertNotIn(
                        "payload_ptr_from_parts(base, payload_offset, slot_size, 0)",
                        body,
                    )

    def test_repeated_full_slot_copy_helpers_cache_payload_base_pointer(
        self,
    ) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            source = (ROOT / "src" / path).read_text()
            with self.subTest(path=path):
                body = _rust_function_body(
                    source,
                    "copy_repeated_full_slot_records_into_slots",
                )

                self.assertIn("let payload_base = base.add(payload_offset);", body)
                self.assertIn("payload_base.add(start_index * slot_size)", body)
                self.assertIn("payload_base,", body)
                self.assertNotIn(
                    "payload_ptr_from_parts(base, payload_offset, slot_size, start_index)",
                    body,
                )
                self.assertNotIn(
                    "payload_ptr_from_parts(base, payload_offset, slot_size, 0)",
                    body,
                )

    def test_fixed_spsc_contiguous_receive_helper_caches_payload_base_pointer(
        self,
    ) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        body = _rust_function_body(source, "copy_records_from_ring")

        self.assertIn("let payload_base = base.add(payload_offset);", body)
        self.assertIn("payload_base.add(start_index * record_size)", body)
        self.assertIn("payload_base,", body)
        self.assertNotIn(
            "payload_ptr_from_parts(base, payload_offset, record_size, start_index)",
            body,
        )
        self.assertNotIn(
            "payload_ptr_from_parts(base, payload_offset, record_size, 0)",
            body,
        )

    def test_fixed_spsc_contiguous_send_helper_caches_payload_base_pointer(
        self,
    ) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        body = _rust_function_body(source, "copy_records_into_ring")

        self.assertIn("let payload_base = base.add(payload_offset);", body)
        self.assertIn("payload_base.add(start_index * record_size)", body)
        self.assertIn("payload_base,", body)
        self.assertNotIn(
            "payload_ptr_from_parts(base, payload_offset, record_size, start_index)",
            body,
        )
        self.assertNotIn(
            "payload_ptr_from_parts(base, payload_offset, record_size, 0)",
            body,
        )

    def test_fixed_spsc_repeated_send_helper_caches_payload_base_pointer(
        self,
    ) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        body = _rust_function_body(source, "copy_repeated_record_into_ring")

        self.assertIn("let payload_base = base.add(payload_offset);", body)
        self.assertIn("payload_base.add(start_index * record_size)", body)
        self.assertIn("payload_base,", body)
        self.assertNotIn(
            "payload_ptr_from_parts(base, payload_offset, record_size, start_index)",
            body,
        )
        self.assertNotIn(
            "payload_ptr_from_parts(base, payload_offset, record_size, 0)",
            body,
        )

    def test_public_put_many_from_buffer_paths_cache_buffer_len(self) -> None:
        single_message_check = {
            "queue.rs": "buffer_len < payload_size",
            "spsc_queue.rs": "buffer_len < payload_size",
            "fixed_queue.rs": "buffer_len < record_size",
            "fixed_spsc_queue.rs": "buffer_len < record_size",
        }
        for path, check in single_message_check.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many_from")

                self.assertIn("let buffer_len = buffer.len_bytes();", body)
                self.assertEqual(body.count("buffer.len_bytes()"), 1)
                self.assertIn(check, body)
                self.assertIn("buffer_len < required_len", body)

    def test_public_put_many_from_bytes_paths_cache_data_len(self) -> None:
        single_message_check = {
            "queue.rs": "data_len < payload_size",
            "spsc_queue.rs": "data_len < payload_size",
            "fixed_queue.rs": "data_len < record_size",
            "fixed_spsc_queue.rs": "data_len < record_size",
        }
        for path, check in single_message_check.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many_from_bytes")

                self.assertIn("let data_len = data.len();", body)
                self.assertEqual(body.count("data.len()"), 1)
                self.assertIn(check, body)
                self.assertIn("data_len < required_len", body)

    def test_variable_public_receive_buffer_paths_cache_slot_size(self) -> None:
        stride_methods = {
            "get_many_into": (
                "buffer_len < target_stride",
                "let required_len = target_stride",
                ".checked_mul(max_messages)",
            ),
            "get_many_into_lengths": (
                "buffer_len < target_stride",
                "let required_len = target_stride",
                ".checked_mul(max_messages)",
            ),
            "get_many_into_count": (
                "buffer_len < target_stride",
                "let required_len = target_stride",
                ".checked_mul(max_messages)",
            ),
            "get_into": (
                "buffer_len < target_stride",
                "get_into_ptr_loop(target_addr, target_stride",
            ),
        }
        payload_methods = (
            "get_many_into_packed_count",
            "get_many_fixed_into_count_unchecked",
            "get_many_fixed_into_lengths_unchecked",
        )
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name, snippets in stride_methods.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let target_stride = self.ring.slot_size();", body)
                    self.assertEqual(body.count("self.ring.slot_size()"), 1)
                    for snippet in snippets:
                        self.assertIn(snippet, body)

            for name in payload_methods:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let slot_size = self.ring.slot_size();", body)
                    self.assertEqual(body.count("self.ring.slot_size()"), 1)
                    self.assertIn("payload_size > slot_size", body)

    def test_variable_public_receive_buffer_paths_cache_buffer_len(self) -> None:
        methods = (
            "get_many_into",
            "get_many_into_lengths",
            "get_many_into_count",
            "get_many_into_packed_count",
            "get_many_fixed_into_count_unchecked",
            "get_many_fixed_into_lengths_unchecked",
            "get_into",
        )
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in methods:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let buffer_len = buffer.len_bytes();", body)
                    self.assertEqual(body.count("buffer.len_bytes()"), 1)
                    self.assertIn("buffer_len <", body)

    def test_fixed_receive_buffer_paths_cache_buffer_len(self) -> None:
        methods = (
            "get_many_into_lengths",
            "get_many_fixed_into_count_unchecked_with_record_size",
            "get_many_fixed_into_lengths_unchecked",
            "get_into",
        )
        for path in ("fixed_queue.rs", "fixed_spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in methods:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let buffer_len = buffer.len_bytes();", body)
                    self.assertEqual(body.count("buffer.len_bytes()"), 1)
                    self.assertIn("buffer_len <", body)

    def test_receive_length_buffer_paths_use_writable_length_buffer_helper(self) -> None:
        methods = (
            "get_many_into_lengths",
            "get_many_fixed_into_lengths_unchecked",
        )
        for path in (
            "queue.rs",
            "spsc_queue.rs",
            "fixed_queue.rs",
            "fixed_spsc_queue.rs",
        ):
            source = (ROOT / "src" / path).read_text()
            for name in methods:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn(
                        "WritableLengthBuffer::get(lengths, length_record_size)",
                        body,
                    )
                    self.assertIn(
                        "WritableLengthBuffer::get(lengths, required_lengths_len)",
                        body,
                    )
                    self.assertEqual(
                        body.count("WritableLengthBuffer::get(lengths, "),
                        2,
                    )
                    self.assertEqual(body.count("let lengths_addr = lengths.buf_addr();"), 2)
                    self.assertNotIn("PyBuffer::<u64>::get", body)
                    self.assertNotIn("lengths.len_bytes()", body)

    def test_variable_receive_length_loops_reuse_cached_target_stride(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in ("get_many_into_lengths_loop", "get_many_into_u64_lengths_loop"):
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertNotIn("self.ring.slot_size()", body)
                    self.assertIn("let mut target = target_addr as *mut u8;", body)
                    self.assertIn("target = unsafe { target.add(loaded * target_stride) };", body)
                    self.assertNotIn("target_addr + target_offset", body)
                    self.assertNotIn("PayloadTooLarge", body)

    def test_slot_sized_receive_loops_use_full_stride_ring_paths(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()

            public_count = _rust_function_body(source, "get_many_into_count")
            compact_public_count = "".join(public_count.split())
            self.assertIn("get_many_full_stride_into_count_loop(", public_count)
            self.assertIn(
                "get_many_full_stride_into_count_loop(target_addr,target_stride,max_messages",
                compact_public_count,
            )
            self.assertNotIn(
                "get_many_into_count_loop(target_addr, target_stride",
                public_count,
            )

            count_loop = _rust_function_body(
                source,
                "get_many_full_stride_into_count_loop",
            )
            signature_start = source.rindex(
                "fn get_many_full_stride_into_count_loop", 0, source.index(count_loop)
            )
            signature = source[signature_start : source.index("{", signature_start)]
            self.assertNotIn("self.ring.slot_size()", count_loop)
            self.assertIn("target_stride: usize", signature)
            self.assertIn(
                "try_get_many_full_stride_into_ptr_nonempty(target, remaining)",
                count_loop,
            )
            self.assertNotIn("try_get_many_full_stride_into_ptr(target, remaining)", count_loop)
            self.assertNotIn("try_get_many_into_ptr(target, target_stride", count_loop)
            self.assertNotIn("PayloadTooLarge", count_loop)
            self.assertNotIn("unreachable!", count_loop)
            self.assertIn("TryGetManyFixedInto::Loaded(loaded) => {", count_loop)

            packed_count_loop = _rust_function_body(source, "get_many_into_count_loop")
            self.assertIn(
                "try_get_many_into_ptr_nonempty(target, target_stride",
                packed_count_loop,
            )
            self.assertNotIn("try_get_many_into_ptr(target, target_stride", packed_count_loop)

            for name, fast_call, old_call in (
                (
                    "get_many_into_lengths_loop",
                    "try_get_many_full_stride_into_ptr_with_lengths_nonempty(",
                    "try_get_many_into_ptr_with_lengths(",
                ),
                (
                    "get_many_into_u64_lengths_loop",
                    "try_get_many_full_stride_into_ptr_with_u64_lengths_nonempty(",
                    "try_get_many_into_ptr_with_u64_lengths(",
                ),
            ):
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn(fast_call, body)
                    self.assertNotIn(old_call, body)
                    self.assertNotIn("PayloadTooLarge", body)
                    self.assertNotIn("unreachable!", body)
                    self.assertIn("TryGetManyFixedInto::Loaded(loaded) => {", body)

        for path in ("ring.rs", "spsc_ring.rs"):
            source = (ROOT / "src" / path).read_text()
            wrapper = _rust_function_body(source, "try_get_many_full_stride_into_ptr")
            wrapper_start = source.index("pub unsafe fn try_get_many_full_stride_into_ptr(")
            wrapper_signature = source[wrapper_start : source.index("{", wrapper_start)]
            self.assertIn("if max_messages == 0", wrapper)
            self.assertIn("try_get_many_full_stride_into_ptr_nonempty", wrapper)
            self.assertNotIn("target_stride", wrapper)
            self.assertNotIn("PayloadTooLarge", wrapper)
            self.assertIn("-> TryGetManyFixedInto", wrapper_signature)

            for name in (
                "try_get_many_full_stride_into_ptr_nonempty",
                "try_get_many_full_stride_into_ptr_with_lengths_nonempty",
                "try_get_many_full_stride_into_ptr_with_u64_lengths_nonempty",
            ):
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    self.assertNotIn("if max_messages == 0", body)
                    self.assertIn("debug_assert_ne!(max_messages, 0);", body)
                    if name == "try_get_many_full_stride_into_ptr_nonempty":
                        self.assertNotIn(
                            "try_get_many_full_stride_into_ptr_with_length_writer_nonempty",
                            body,
                        )
                        self.assertIn(
                            "std::ptr::copy_nonoverlapping(payload, target_ptr, len);",
                            body,
                        )
                        self.assertIn("target_ptr = target_ptr.add(slot_size);", body)
                        self.assertIn(
                            "slot.sequence.store(release_sequence, Ordering::Release);",
                            body,
                        )
                    elif name == "try_get_many_full_stride_into_ptr_with_lengths_nonempty":
                        self.assertNotIn(
                            "try_get_many_full_stride_into_ptr_with_length_writer_nonempty",
                            body,
                        )
                        self.assertIn("lengths_ptr.write(len);", body)
                        self.assertIn(
                            "std::ptr::copy_nonoverlapping(payload, target_ptr, len);",
                            body,
                        )
                        self.assertIn("target_ptr = target_ptr.add(slot_size);", body)
                        self.assertIn(
                            "slot.sequence.store(release_sequence, Ordering::Release);",
                            body,
                        )
                    elif name == "try_get_many_full_stride_into_ptr_with_u64_lengths_nonempty":
                        self.assertNotIn(
                            "try_get_many_full_stride_into_ptr_with_length_writer_nonempty",
                            body,
                        )
                        self.assertIn(
                            "std::ptr::write_unaligned(lengths_ptr as *mut u64, len as u64);",
                            body,
                        )
                        self.assertIn(
                            "std::ptr::copy_nonoverlapping(payload, target_ptr, len);",
                            body,
                        )
                        self.assertIn("target_ptr = target_ptr.add(slot_size);", body)
                        self.assertIn(
                            "slot.sequence.store(release_sequence, Ordering::Release);",
                            body,
                        )

            self.assertNotIn(
                "fn try_get_many_full_stride_into_ptr_with_length_writer_nonempty",
                source,
            )

    def test_variable_packed_count_full_slot_receive_uses_full_stride_paths(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "get_many_into_packed_count")
                compact_body = "".join(body.split())
                single_branch = _rust_blocks_after_marker(body, "if max_messages == 1")[0]

                self.assertIn("use_full_slot_copy_path(payload_size, slot_size)", body)
                self.assertIn(
                    "use_full_slot_copy_path(payload_size, slot_size)",
                    single_branch,
                )
                self.assertIn("get_fixed_into_ptr_unchecked_loop(", single_branch)
                self.assertIn("get_into_ptr_loop(", single_branch)
                self.assertLess(
                    single_branch.index("get_fixed_into_ptr_unchecked_loop("),
                    single_branch.index("get_into_ptr_loop("),
                )

                self.assertIn(
                    "get_many_full_stride_into_count_loop(target_addr,slot_size,max_messages",
                    compact_body,
                )
                self.assertIn(
                    "get_many_into_count_loop(target_addr,payload_size,max_messages",
                    compact_body,
                )
                self.assertLess(
                    compact_body.index("get_many_full_stride_into_count_loop("),
                    compact_body.index("get_many_into_count_loop("),
                )

    def test_variable_public_unchecked_fixed_count_dispatches_full_slot_batches(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(
                    source, "get_many_fixed_into_count_unchecked"
                )
                compact_body = "".join(body.split())

                self.assertIn("use_full_slot_copy_path(payload_size, slot_size)", body)
                self.assertIn(
                    "get_many_fixed_full_slots_into_count_unchecked_loop(target_addr,slot_size,max_messages",
                    compact_body,
                )
                self.assertIn(
                    "get_many_fixed_into_count_unchecked_loop(target_addr,payload_size,slot_size,max_messages",
                    compact_body,
                )
                self.assertLess(
                    compact_body.index(
                        "get_many_fixed_full_slots_into_count_unchecked_loop("
                    ),
                    compact_body.index("get_many_fixed_into_count_unchecked_loop("),
                )

    def test_receive_loops_advance_pointer_cursors_instead_of_byte_offsets(
        self,
    ) -> None:
        variable_cases = {
            "get_many_into_count_loop": (),
            "get_many_into_lengths_loop": (
                "let mut lengths = lengths_addr as *mut usize;",
                "lengths = unsafe { lengths.add(loaded) };",
            ),
            "get_many_into_u64_lengths_loop": (
                "let mut lengths = lengths_addr as *mut u64;",
                "lengths = unsafe { lengths.add(loaded) };",
            ),
        }
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name, markers in variable_cases.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let mut target = target_addr as *mut u8;", body)
                    self.assertIn("target = unsafe { target.add(loaded * target_stride) };", body)
                    self.assertNotIn("let mut target_offset = 0;", body)
                    self.assertNotIn("target_addr + target_offset", body)
                    self.assertNotIn("count * target_stride", body)
                    for marker in markers:
                        self.assertIn(marker, body)
                    if markers:
                        self.assertNotIn("lengths_addr + lengths_offset", body)
                        self.assertNotIn("lengths_offset += loaded * length_stride;", body)
                    self.assertNotIn("count * size_of::<", body)

        for path in ("fixed_queue.rs", "fixed_spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            body = _rust_function_body(source, "get_many_into_count_loop")

            with self.subTest(path=path, name="get_many_into_count_loop"):
                self.assertIn("let mut target = target_addr as *mut u8;", body)
                self.assertIn("target = unsafe { target.add(loaded * record_size) };", body)
                self.assertNotIn("let mut target_offset = 0;", body)
                self.assertNotIn("target_addr + target_offset", body)
                self.assertNotIn("count * record_size", body)

    def test_receive_loops_trust_positive_loaded_counts(self) -> None:
        cases_by_path = {
            "queue.rs": (
                "get_many_into_lengths_loop",
                "get_many_into_u64_lengths_loop",
                "get_many_full_stride_into_count_loop",
                "get_many_into_count_loop",
                "get_many_fixed_into_count_unchecked_loop",
            ),
            "spsc_queue.rs": (
                "get_many_into_lengths_loop",
                "get_many_into_u64_lengths_loop",
                "get_many_full_stride_into_count_loop",
                "get_many_into_count_loop",
                "get_many_fixed_into_count_unchecked_loop",
            ),
            "fixed_queue.rs": ("get_many_into_count_loop",),
            "fixed_spsc_queue.rs": ("get_many_into_count_loop",),
        }
        for path, helpers in cases_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for helper in helpers:
                with self.subTest(path=path, helper=helper):
                    body = _rust_function_body(source, helper)
                    result_enum = (
                        "TryGetManyFixedInto"
                        if helper == "get_many_fixed_into_count_unchecked_loop"
                        or helper == "get_many_full_stride_into_count_loop"
                        or helper == "get_many_into_lengths_loop"
                        or helper == "get_many_into_u64_lengths_loop"
                        or path in ("fixed_queue.rs", "fixed_spsc_queue.rs")
                        else "TryGetMany"
                    )

                    self.assertIn("while remaining > 0", body)
                    self.assertNotIn(f"{result_enum}::Loaded(0)", body)
                    self.assertIn(f"{result_enum}::Loaded(loaded) => {{", body)
                    self.assertIn("debug_assert_ne!(loaded, 0);", body)

    def test_fixed_receive_loops_do_not_handle_impossible_payload_too_large(
        self,
    ) -> None:
        cases_by_path = {
            "queue.rs": ("get_many_fixed_into_count_unchecked_loop",),
            "spsc_queue.rs": ("get_many_fixed_into_count_unchecked_loop",),
            "fixed_queue.rs": ("get_many_into_count_loop",),
            "fixed_spsc_queue.rs": ("get_many_into_count_loop",),
        }
        for path, helpers in cases_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for helper in helpers:
                with self.subTest(path=path, helper=helper):
                    body = _rust_function_body(source, helper)

                    self.assertIn("while remaining > 0", body)
                    self.assertIn("TryGetManyFixedInto::Loaded(loaded) => {", body)
                    self.assertNotIn("PayloadTooLarge", body)

    def test_producer_loops_trust_positive_stored_counts(self) -> None:
        cases_by_path = {
            "queue.rs": (
                "put_many_from_loop",
                "put_many_full_slots_from_loop",
                "put_many_payloads_loop",
                "put_many_full_slot_ptrs_loop",
                "put_many_repeated_loop",
                "put_many_repeated_full_slots_loop",
            ),
            "spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_full_slots_from_loop",
                "put_many_payloads_loop",
                "put_many_full_slot_ptrs_loop",
                "put_many_repeated_loop",
                "put_many_repeated_full_slots_loop",
            ),
            "fixed_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
            "fixed_spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
        }
        for path, helpers in cases_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for helper in helpers:
                with self.subTest(path=path, helper=helper):
                    body = _rust_function_body(source, helper)

                    self.assertIn("while remaining > 0", body)
                    self.assertIn("let request = producer_request_size(", body)
                    self.assertNotIn("TryPutMany::Stored(0)", body)
                    self.assertIn("TryPutMany::Stored(count) => {", body)
                    self.assertIn("debug_assert_ne!(count, 0);", body)

    def test_producer_loops_return_max_messages_after_draining_remaining(self) -> None:
        cases_by_path = {
            "queue.rs": (
                "put_many_from_loop",
                "put_many_full_slots_from_loop",
                "put_many_payloads_loop",
                "put_many_full_slot_ptrs_loop",
                "put_many_repeated_loop",
                "put_many_repeated_full_slots_loop",
            ),
            "spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_full_slots_from_loop",
                "put_many_payloads_loop",
                "put_many_full_slot_ptrs_loop",
                "put_many_repeated_loop",
                "put_many_repeated_full_slots_loop",
            ),
            "fixed_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
            "fixed_spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
        }
        for path, helpers in cases_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for helper in helpers:
                with self.subTest(path=path, helper=helper):
                    body = _rust_function_body(source, helper)
                    loop_body = body[body.index("while remaining > 0") :]

                    self.assertIn("while remaining > 0", body)
                    self.assertIn("remaining -= count;", body)
                    self.assertIn("Ok(max_messages)", loop_body)
                    self.assertNotIn("Ok(max_messages - remaining)", loop_body)

    def test_receive_loops_return_max_messages_after_draining_remaining(self) -> None:
        cases_by_path = {
            "queue.rs": (
                "get_many_into_count_loop",
                "get_many_into_lengths_loop",
                "get_many_into_u64_lengths_loop",
                "get_many_full_stride_into_count_loop",
                "get_many_fixed_into_count_unchecked_loop",
                "get_many_fixed_full_slots_into_count_unchecked_loop",
            ),
            "spsc_queue.rs": (
                "get_many_into_count_loop",
                "get_many_into_lengths_loop",
                "get_many_into_u64_lengths_loop",
                "get_many_full_stride_into_count_loop",
                "get_many_fixed_into_count_unchecked_loop",
                "get_many_fixed_full_slots_into_count_unchecked_loop",
            ),
            "fixed_queue.rs": ("get_many_into_count_loop",),
            "fixed_spsc_queue.rs": ("get_many_into_count_loop",),
        }
        for path, helpers in cases_by_path.items():
            source = (ROOT / "src" / path).read_text()
            for helper in helpers:
                with self.subTest(path=path, helper=helper):
                    body = _rust_function_body(source, helper)
                    loop_body = body[body.rindex("while remaining > 0") :]

                    self.assertIn("remaining -= loaded;", loop_body)
                    self.assertIn("remaining < max_messages", loop_body)
                    self.assertIn("return Ok(max_messages - remaining);", loop_body)
                    self.assertRegex(loop_body.rstrip(), r"Ok\(max_messages\)\s*\}$")
                    self.assertNotRegex(
                        loop_body.rstrip(), r"Ok\(max_messages - remaining\)\s*\}$"
                    )

    def test_variable_producer_loops_use_nonempty_ring_batch_paths(self) -> None:
        queue_cases = {
            "put_many_from_loop": (
                "try_put_many_from_ptr_nonempty(source, payload_size, request)",
                "try_put_many_from_ptr(source, payload_size, request)",
            ),
            "put_many_full_slots_from_loop": (
                "try_put_many_full_slots_from_ptr_nonempty(source, request)",
                "try_put_many_full_slots_from_ptr(source, request)",
            ),
            "put_many_payloads_loop": (
                "try_put_many_from_payloads_nonempty(payloads, request)",
                "try_put_many_from_payloads(payloads, request)",
            ),
            "put_many_full_slot_ptrs_loop": (
                "try_put_many_full_slots_from_ptr_array_nonempty(source_ptrs, request)",
                "try_put_many_full_slots_from_ptr_array(source_ptrs, request)",
            ),
            "put_many_repeated_loop": (
                "try_put_many_repeated_from_ptr_nonempty(source, payload_size, request)",
                "try_put_many_repeated_from_ptr(source, payload_size, request)",
            ),
            "put_many_repeated_full_slots_loop": (
                "try_put_many_repeated_full_slots_from_ptr_nonempty(source, request)",
                "try_put_many_repeated_full_slots_from_ptr(source, request)",
            ),
        }
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name, (fast_call, checked_call) in queue_cases.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    compact_body = "".join(body.split()).replace(",)", ")")

                    self.assertIn("while remaining > 0", body)
                    self.assertIn("".join(fast_call.split()), compact_body)
                    self.assertNotIn("".join(checked_call.split()), compact_body)

        ring_helpers = (
            "try_put_many_from_ptr",
            "try_put_many_full_slots_from_ptr",
            "try_put_many_full_slots_from_ptr_array",
            "try_put_many_from_payloads",
            "try_put_many_repeated_from_ptr",
            "try_put_many_repeated_full_slots_from_ptr",
        )
        for path in ("ring.rs", "spsc_ring.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in ring_helpers:
                nonempty = f"{name}_nonempty"
                with self.subTest(path=path, name=name):
                    wrapper = _rust_function_body(source, name)
                    body = _rust_function_body(source, nonempty)

                    self.assertIn("if max_messages == 0", wrapper)
                    self.assertIn(nonempty, wrapper)
                    self.assertNotIn("if max_messages == 0", body)
                    self.assertIn("debug_assert_ne!(max_messages, 0);", body)

    def test_fixed_producer_loops_use_nonempty_ring_batch_paths(self) -> None:
        queue_cases = {
            "fixed_queue.rs": {
                "put_many_from_loop": (
                    "try_put_many_fixed_from_ptr_nonempty(source, request)",
                    "try_put_many_fixed_from_ptr(source, request)",
                ),
                "put_many_ptr_array_loop": (
                    "try_put_many_fixed_from_ptr_array_nonempty(source_ptrs, request)",
                    "try_put_many_fixed_from_ptr_array(source_ptrs, request)",
                ),
                "put_many_repeated_loop": (
                    "try_put_many_fixed_repeated_from_ptr_nonempty(source, request)",
                    "try_put_many_fixed_repeated_from_ptr(source, request)",
                ),
            },
            "fixed_spsc_queue.rs": {
                "put_many_from_loop": (
                    "try_put_many_from_ptr_nonempty(source, request)",
                    "try_put_many_from_ptr(source, request)",
                ),
                "put_many_ptr_array_loop": (
                    "try_put_many_from_ptr_array_nonempty(source_ptrs, request)",
                    "try_put_many_from_ptr_array(source_ptrs, request)",
                ),
                "put_many_repeated_loop": (
                    "try_put_many_repeated_from_ptr_nonempty(source, request)",
                    "try_put_many_repeated_from_ptr(source, request)",
                ),
            },
        }
        for path, helpers in queue_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, (fast_call, checked_call) in helpers.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    compact_body = "".join(body.split()).replace(",)", ")")

                    self.assertIn("while remaining > 0", body)
                    self.assertIn("".join(fast_call.split()), compact_body)
                    self.assertNotIn("".join(checked_call.split()), compact_body)

        ring_cases = {
            "ring.rs": (
                "try_put_many_fixed_from_ptr",
                "try_put_many_fixed_from_ptr_array",
                "try_put_many_fixed_repeated_from_ptr",
            ),
            "fixed_spsc_ring.rs": (
                "try_put_many_from_ptr",
                "try_put_many_from_ptr_array",
                "try_put_many_repeated_from_ptr",
            ),
        }
        for path, names in ring_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                nonempty = f"{name}_nonempty"
                with self.subTest(path=path, name=name):
                    wrapper = _rust_function_body(source, name)
                    body = _rust_function_body(source, nonempty)

                    self.assertIn("if max_messages == 0", wrapper)
                    self.assertIn(nonempty, wrapper)
                    self.assertNotIn("if max_messages == 0", body)
                    self.assertIn("debug_assert_ne!(max_messages, 0);", body)

    def test_fixed_spsc_consumer_loop_uses_nonempty_ring_batch_path(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_queue.rs").read_text()
        body = _rust_function_body(source, "get_many_into_count_loop")

        self.assertIn("while remaining > 0", body)
        self.assertIn("try_get_many_into_ptr_nonempty(target, remaining)", body)
        self.assertNotIn("try_get_many_into_ptr(target, remaining)", body)

        ring_source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        wrapper = _rust_function_body(ring_source, "try_get_many_into_ptr")
        nonempty = _rust_function_body(ring_source, "try_get_many_into_ptr_nonempty")

        self.assertIn("if max_messages == 0", wrapper)
        self.assertIn("try_get_many_into_ptr_nonempty(target, max_messages)", wrapper)
        self.assertNotIn("if max_messages == 0", nonempty)
        self.assertIn("debug_assert_ne!(max_messages, 0);", nonempty)

    def test_fixed_shared_consumer_loop_uses_nonempty_ring_batch_path(self) -> None:
        source = (ROOT / "src" / "fixed_queue.rs").read_text()
        body = _rust_function_body(source, "get_many_into_count_loop")

        self.assertIn("while remaining > 0", body)
        self.assertIn("try_get_many_full_slots_into_ptr_nonempty(target, remaining)", body)
        self.assertNotIn("try_get_many_full_slots_into_ptr(target, remaining)", body)

        ring_source = (ROOT / "src" / "ring.rs").read_text()
        wrapper = _rust_function_body(ring_source, "try_get_many_full_slots_into_ptr")
        nonempty = _rust_function_body(ring_source, "try_get_many_full_slots_into_ptr_nonempty")

        self.assertIn("if max_messages == 0", wrapper)
        self.assertIn("try_get_many_full_slots_into_ptr_nonempty(target, max_messages)", wrapper)
        self.assertNotIn("if max_messages == 0", nonempty)
        self.assertIn("debug_assert_ne!(max_messages, 0);", nonempty)

    def test_variable_consumer_loops_use_nonempty_ring_batch_paths(self) -> None:
        queue_cases = {
            "queue.rs": {
                "get_many_into_count_loop": (
                    "try_get_many_into_ptr_nonempty(target, target_stride, remaining)",
                    "try_get_many_into_ptr(target, target_stride, remaining)",
                ),
                "get_many_fixed_into_count_unchecked_loop": (
                    "try_get_many_fixed_into_ptr_unchecked_nonempty(target, payload_size, remaining)",
                    "try_get_many_fixed_into_ptr_unchecked(target, payload_size, remaining)",
                ),
                "get_many_fixed_full_slots_into_count_unchecked_loop": (
                    "try_get_many_full_slots_into_ptr_nonempty(target, remaining)",
                    "try_get_many_full_slots_into_ptr(target, remaining)",
                ),
            },
            "spsc_queue.rs": {
                "get_many_into_count_loop": (
                    "try_get_many_into_ptr_nonempty(target, target_stride, remaining)",
                    "try_get_many_into_ptr(target, target_stride, remaining)",
                ),
                "get_many_fixed_into_count_unchecked_loop": (
                    "try_get_many_fixed_into_ptr_unchecked_nonempty(target, payload_size, remaining)",
                    "try_get_many_fixed_into_ptr_unchecked(target, payload_size, remaining)",
                ),
                "get_many_fixed_full_slots_into_count_unchecked_loop": (
                    "try_get_many_full_slots_into_ptr_nonempty(target, remaining)",
                    "try_get_many_full_slots_into_ptr(target, remaining)",
                ),
            },
        }
        for path, helpers in queue_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, (fast_call, checked_call) in helpers.items():
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    compact_body = "".join(body.split()).replace(",)", ")")

                    self.assertIn("while remaining > 0", body)
                    self.assertIn("".join(fast_call.split()), compact_body)
                    self.assertNotIn("".join(checked_call.split()), compact_body)

        ring_helpers = (
            "try_get_many_into_ptr",
            "try_get_many_fixed_into_ptr_unchecked",
            "try_get_many_full_slots_into_ptr",
        )
        for path in ("ring.rs", "spsc_ring.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in ring_helpers:
                nonempty = f"{name}_nonempty"
                with self.subTest(path=path, name=name):
                    wrapper = _rust_function_body(source, name)
                    body = _rust_function_body(source, nonempty)

                    self.assertIn("if max_messages == 0", wrapper)
                    self.assertIn(nonempty, wrapper)
                    self.assertNotIn("if max_messages == 0", body)
                    self.assertIn("debug_assert_ne!(max_messages, 0);", body)

    def test_claim_consumer_loops_use_nonempty_ring_batch_paths(self) -> None:
        queue_cases = {
            "queue.rs": (
                "try_get_many_claim_nonempty(max_messages)",
                "try_get_many_claim(max_messages)",
            ),
            "spsc_queue.rs": (
                "try_get_many_claim_nonempty(max_messages)",
                "try_get_many_claim(max_messages)",
            ),
            "fixed_queue.rs": (
                "try_get_many_fixed_claim_nonempty(max_messages)",
                "try_get_many_fixed_claim(max_messages)",
            ),
            "fixed_spsc_queue.rs": (
                "try_claim_get_many_nonempty(max_messages)",
                "try_claim_get_many(max_messages)",
            ),
        }
        for path, (fast_call, checked_call) in queue_cases.items():
            source = (ROOT / "src" / path).read_text()
            body = _rust_function_body(source, "get_many_claim_loop")
            compact_body = "".join(body.split())

            with self.subTest(path=path):
                self.assertIn("loop {", body)
                self.assertIn("".join(fast_call.split()), compact_body)
                self.assertNotIn("".join(checked_call.split()), compact_body)

        ring_cases = {
            "ring.rs": (
                "try_get_many_claim",
                "try_get_many_fixed_claim",
            ),
            "spsc_ring.rs": ("try_get_many_claim",),
            "fixed_spsc_ring.rs": ("try_claim_get_many",),
        }
        for path, names in ring_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                nonempty = f"{name}_nonempty"
                with self.subTest(path=path, name=name):
                    wrapper = _rust_function_body(source, name)
                    body = _rust_function_body(source, nonempty)

                    self.assertIn("if max_messages == 0", wrapper)
                    self.assertIn(nonempty, wrapper)
                    self.assertNotIn("if max_messages == 0", body)
                    self.assertIn("debug_assert_ne!(max_messages, 0);", body)

    def test_python_batch_loops_advance_remaining_cursors(self) -> None:
        send_cases = {
            "queue.rs": (
                "put_many_from_loop",
                "put_many_payloads_loop",
                "put_many_repeated_loop",
            ),
            "spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_payloads_loop",
                "put_many_repeated_loop",
            ),
            "fixed_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
            "fixed_spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
        }
        receive_cases = {
            "queue.rs": (
                "get_many_into_count_loop",
                "get_many_into_lengths_loop",
                "get_many_into_u64_lengths_loop",
                "get_many_fixed_into_count_unchecked_loop",
            ),
            "spsc_queue.rs": (
                "get_many_into_count_loop",
                "get_many_into_lengths_loop",
                "get_many_into_u64_lengths_loop",
                "get_many_fixed_into_count_unchecked_loop",
            ),
            "fixed_queue.rs": ("get_many_into_count_loop",),
            "fixed_spsc_queue.rs": ("get_many_into_count_loop",),
        }

        for path, names in send_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let mut remaining = max_messages;", body)
                    self.assertIn("while remaining > 0", body)
                    self.assertIn("remaining -= count;", body)
                    self.assertNotIn("while written < max_messages", body)
                    self.assertNotIn("max_messages - written", body)

        for path, names in receive_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let mut remaining = max_messages;", body)
                    self.assertIn("while remaining > 0", body)
                    self.assertIn("remaining -= loaded;", body)
                    self.assertNotIn("while count < max_messages", body)
                    self.assertNotIn("max_messages - count", body)

    def test_python_batch_loops_derive_processed_count_from_remaining(self) -> None:
        send_cases = {
            "queue.rs": (
                "put_many_from_loop",
                "put_many_payloads_loop",
                "put_many_repeated_loop",
            ),
            "spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_payloads_loop",
                "put_many_repeated_loop",
            ),
            "fixed_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
            "fixed_spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
        }
        receive_cases = {
            "queue.rs": (
                "get_many_into_count_loop",
                "get_many_into_lengths_loop",
                "get_many_into_u64_lengths_loop",
                "get_many_fixed_into_count_unchecked_loop",
            ),
            "spsc_queue.rs": (
                "get_many_into_count_loop",
                "get_many_into_lengths_loop",
                "get_many_into_u64_lengths_loop",
                "get_many_fixed_into_count_unchecked_loop",
            ),
            "fixed_queue.rs": ("get_many_into_count_loop",),
            "fixed_spsc_queue.rs": ("get_many_into_count_loop",),
        }

        for path, names in send_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("Ok(max_messages)", body)
                    self.assertNotIn("Ok(max_messages - remaining)", body)
                    self.assertNotIn("let mut written = 0;", body)
                    self.assertNotIn("written += count;", body)
                    self.assertNotIn("Ok(written)", body)

        for path, names in receive_cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("max_messages - remaining", body)
                    self.assertIn("remaining < max_messages", body)
                    self.assertNotIn("let mut count = 0;", body)
                    self.assertNotIn("count += loaded;", body)
                    self.assertNotIn("if count > 0", body)
                    self.assertNotIn("Ok(count)", body)

    def test_variable_private_full_slot_decisions_reuse_cached_slot_size(self) -> None:
        methods = (
            "get_fixed_into_ptr_unchecked_loop",
            "put_from_ptr_loop",
            "put_many_from_loop",
            "put_many_repeated_loop",
            "get_many_fixed_into_count_unchecked_loop",
        )
        for path in ("queue.rs", "spsc_queue.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in methods:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertNotIn("self.ring.slot_size()", body)
                    self.assertIn("slot_size", body)

    def test_variable_mixed_payload_put_many_loop_has_no_dead_full_slot_branch(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                put_many = _rust_function_body(source, "put_many")
                loop_body = _rust_function_body(source, "put_many_payloads_loop")

                self.assertIn("} else if all_payloads_full_slot {", put_many)
                self.assertIn("self.put_many_full_slot_ptrs_loop(", put_many)
                self.assertIn(
                    "self.put_many_payloads_loop(payloads_addr, count, block, deadline)",
                    put_many,
                )
                self.assertNotIn("full_slot_payloads", loop_body)
                self.assertNotIn("try_put_many_full_slot_payloads", loop_body)
                self.assertIn("try_put_many_from_payloads_nonempty(payloads, request)", loop_body)

    def test_variable_rings_do_not_keep_unused_full_slot_payload_struct_path(
        self,
    ) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()

                self.assertNotIn("try_put_many_full_slot_payloads", source)

    def test_variable_put_many_lists_and_tuples_use_direct_item_scan(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn("let item_ptrs = unsafe { list_item_ptrs(list) };", body)
                self.assertIn("let item_ptr = unsafe { *item_ptrs.add(index) };", body)
                self.assertIn("let item_ptrs = unsafe { tuple_item_ptrs(tuple) };", body)
                self.assertNotIn("PyList_GET_ITEM", body)
                self.assertNotIn("PyTuple_GET_ITEM", body)
                self.assertIn("messages.try_iter()", body)

    def test_fixed_put_many_lists_and_tuples_use_direct_item_scan(self) -> None:
        for path in ("fixed_queue.rs", "fixed_spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn("let item_ptrs = unsafe { list_item_ptrs(list) };", body)
                self.assertIn("let item_ptr = unsafe { *item_ptrs.add(index) };", body)
                self.assertIn("let item_ptrs = unsafe { tuple_item_ptrs(tuple) };", body)
                self.assertNotIn("PyList_GET_ITEM", body)
                self.assertNotIn("PyTuple_GET_ITEM", body)
                self.assertIn("messages.try_iter()", body)

    def test_direct_put_many_sequence_scans_use_borrowed_bytes_payloads(self) -> None:
        for path in (
            "queue.rs",
            "spsc_queue.rs",
            "fixed_queue.rs",
            "fixed_spsc_queue.rs",
        ):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn("borrowed_bytes_payload", body)
                self.assertNotIn("Bound::<PyAny>::from_borrowed_ptr", body)

        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        helper = _rust_function_body(source, "borrowed_bytes_payload")
        checked_helper = _rust_function_body(source, "checked_bytes_payload")

        self.assertIn("checked_bytes_payload", helper)
        self.assertIn("Py_INCREF", helper)
        self.assertIn("PyBytes_AS_STRING", checked_helper)
        self.assertIn("Py_SIZE", checked_helper)
        self.assertNotIn("PyBytes_AsStringAndSize", checked_helper)

    def test_bytes_payload_helpers_are_inline_for_batch_scans(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()

        for name in ("checked_bytes_payload", "borrowed_bytes_payload"):
            with self.subTest(name=name):
                marker = f"unsafe fn {name}("
                start = source.index(marker)
                before = source[max(0, start - 80) : start]

                self.assertIn("#[inline(always)]", before)

    def test_repeated_batch_helpers_reuse_borrowed_bytes_payload(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        for name in ("repeated_bytes_from_ptr", "repeated_fixed_bytes_from_ptr"):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("borrowed_bytes_payload", body)
                self.assertNotIn("Bound::<PyAny>::from_borrowed_ptr", body)
                self.assertNotIn(".as_bytes()", body)

    def test_checked_bytes_payload_does_not_incref_tuple_payloads(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        helper = _rust_function_body(source, "checked_bytes_payload")

        self.assertIn("PyBytes_Check", helper)
        self.assertIn("PyBytes_AS_STRING", helper)
        self.assertIn("Py_SIZE", helper)
        self.assertIn("owner: None", helper)
        self.assertNotIn("Py_INCREF", helper)

    def test_tuple_put_many_scans_use_unowned_bytes_payloads(self) -> None:
        for path in (
            "queue.rs",
            "spsc_queue.rs",
            "fixed_queue.rs",
            "fixed_spsc_queue.rs",
        ):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn("push_item_ptr(item_ptr, true)?;", body)
                self.assertIn("push_item_ptr(item_ptr, false)?;", body)
                self.assertIn("checked_bytes_payload(py, item_ptr)?", body)
                self.assertIn("borrowed_bytes_payload(py, item_ptr)?", body)

    def test_unowned_tuple_put_many_does_not_reserve_owner_storage(self) -> None:
        for path in (
            "queue.rs",
            "spsc_queue.rs",
            "fixed_queue.rs",
            "fixed_spsc_queue.rs",
        ):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn(
                    "if first_owner.is_some() || borrowed.owner.is_some() {",
                    body,
                )
                self.assertIn("owners.reserve(capacity_hint.max(repeated_count + 1));", body)

    def test_put_many_iterable_fallback_uses_borrowed_bytes_payload_directly(
        self,
    ) -> None:
        for path in (
            "queue.rs",
            "spsc_queue.rs",
            "fixed_queue.rs",
            "fixed_spsc_queue.rs",
        ):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn("messages.try_iter()", body)
                self.assertIn("let item_ptr = item.as_ptr();", body)
                self.assertIn("push_item_ptr(item_ptr, true)?;", body)
                self.assertNotIn("item.cast::<PyBytes>()", body)

    def test_put_many_scan_skips_borrowed_helper_for_repeated_item_pointer(
        self,
    ) -> None:
        for path in (
            "queue.rs",
            "spsc_queue.rs",
            "fixed_queue.rs",
            "fixed_spsc_queue.rs",
        ):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn(
                    "let mut repeated_item_ptr: Option<*mut ffi::PyObject> = None;",
                    body,
                )
                self.assertIn(
                    "if all_payloads_same && repeated_item_ptr == Some(item_ptr) {",
                    body,
                )
                self.assertIn("borrowed_bytes_payload(py, item_ptr)", body)

    def test_put_many_reuses_sequence_cast_for_capacity_and_scan(self) -> None:
        for path in (
            "queue.rs",
            "spsc_queue.rs",
            "fixed_queue.rs",
            "fixed_spsc_queue.rs",
        ):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn("let list = messages.cast::<PyList>().ok();", body)
                self.assertIn("let tuple = if list.is_none() {", body)
                self.assertIn("if let Some(list) = list {", body)
                self.assertIn("} else if let Some(tuple) = tuple {", body)
                if path in ("queue.rs", "spsc_queue.rs"):
                    self.assertIn(
                        "repeated_bytes_batch(list, tuple,",
                        body,
                    )
                    self.assertNotIn("repeated_bytes_batch(messages", body)
                else:
                    self.assertIn(
                        "repeated_fixed_bytes_batch(list, tuple,",
                        body,
                    )
                    self.assertNotIn("repeated_fixed_bytes_batch(messages", body)
                self.assertNotIn("sequence_capacity_hint(messages)", body)

    def test_repeated_batch_helpers_use_precast_sequence(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        for name in ("repeated_bytes_batch", "repeated_fixed_bytes_batch"):
            with self.subTest(name=name):
                function_start = source.index(f"pub(crate) fn {name}(")
                signature = source[function_start : source.index("{", function_start)]
                body = _rust_function_body(source, name)

                self.assertIn("Option<&Bound<'_, PyList>>", signature)
                self.assertIn("Option<&Bound<'_, PyTuple>>", signature)
                self.assertNotIn("messages.cast::<PyList>()", body)
                self.assertNotIn("messages.cast::<PyTuple>()", body)

    def test_repeated_batch_dispatch_helpers_are_forced_inline(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        for name in (
            "new",
            "ptr",
            "len",
            "matches",
            "empty",
            "repeated_bytes_batch",
            "repeated_fixed_bytes_batch",
            "repeated_list_bytes_batch",
            "repeated_tuple_bytes_batch",
            "repeated_fixed_list_bytes_batch",
            "repeated_fixed_tuple_bytes_batch",
            "repeated_bytes_from_ptr",
            "repeated_fixed_bytes_from_ptr",
        ):
            with self.subTest(name=name):
                marker = f"fn {name}("
                start = source.index(marker)
                before = source[max(0, start - 80) : start]

                self.assertIn("#[inline(always)]", before)

    def test_repeated_payload_match_uses_branch_light_mismatch_mask(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        signature_start = source.index("fn matches(")
        signature = source[signature_start : source.index("{", signature_start)]
        body = _rust_function_body(source, "matches")

        self.assertIn("other: Self", signature)
        self.assertIn("(self.ptr ^ other.ptr) | (self.len ^ other.len)", body)
        self.assertIn("== 0", body)
        self.assertNotIn("ptr: usize", signature)
        self.assertNotIn("len: usize", signature)
        self.assertNotIn("self.ptr == ptr && self.len == len", body)

        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                queue_source = (ROOT / "src" / path).read_text()
                put_many = _rust_function_body(queue_source, "put_many")

                self.assertIn("first_payload.matches(payload)", put_many)
                self.assertNotIn("first_payload.matches(payload.ptr(), payload.len())", put_many)

    def test_repeated_sequence_scans_reject_mismatched_tail_first(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        helper = _rust_function_body(source, "repeated_item_ptr")

        self.assertIn("if count > 1 {", helper)
        self.assertIn("let last_ptr =", helper)
        self.assertIn("if last_ptr as usize != first_addr {", helper)
        self.assertIn("let end = count - 1;", helper)
        self.assertIn("while index < end", helper)

        for name in (
            "repeated_list_bytes_batch",
            "repeated_tuple_bytes_batch",
            "repeated_fixed_list_bytes_batch",
            "repeated_fixed_tuple_bytes_batch",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("repeated_item_ptr(item_ptrs, count)", body)

    def test_repeated_item_pointer_scan_is_unrolled_after_tail_check(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        helper = _rust_function_body(source, "repeated_item_ptr")
        self.assertIn("while end - index >= 8", helper)
        self.assertIn("while index < end", helper)
        last_ptr_check = helper.index("if last_ptr as usize != first_addr {")
        unrolled_loop = helper.index("while end - index >= 8")
        scalar_loop = helper.index("while index < end")

        self.assertLess(last_ptr_check, unrolled_loop)
        self.assertLess(unrolled_loop, scalar_loop)
        self.assertIn("item_ptrs.add(index + 7)", helper)
        self.assertIn("index += 8;", helper)
        self.assertNotIn("for index in 1..(count - 1)", helper)

    def test_repeated_item_pointer_unrolled_scan_uses_branch_light_mismatch_mask(
        self,
    ) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()
        helper = _rust_function_body(source, "repeated_item_ptr")
        unrolled_loop = helper[helper.index("while end - index >= 8") :]

        self.assertIn("let first_addr = first_ptr as usize;", helper)
        self.assertIn("let mismatch = unsafe {", unrolled_loop)
        self.assertIn("^ first_addr", unrolled_loop)
        self.assertIn("| ((*item_ptrs.add(index + 7)) as usize ^ first_addr)", unrolled_loop)
        self.assertIn("if mismatch != 0 {", unrolled_loop)
        self.assertNotIn("let all_match = unsafe", unrolled_loop)
        self.assertNotIn("&& *item_ptrs.add", unrolled_loop)

    def test_sequence_scans_cache_raw_item_pointer_arrays(self) -> None:
        source = (ROOT / "src" / "repeated_payload.rs").read_text()

        for name in ("list_item_ptrs", "tuple_item_ptrs", "repeated_item_ptr"):
            with self.subTest(name=name):
                start = source.index(f"fn {name}(")
                before = source[max(0, start - 80) : start]

                self.assertIn("#[inline(always)]", before)

        self.assertIn("ffi::PyListObject", _rust_function_body(source, "list_item_ptrs"))
        self.assertIn("ffi::PyTupleObject", _rust_function_body(source, "tuple_item_ptrs"))
        self.assertIn(
            "let first_ptr = unsafe { *item_ptrs };",
            _rust_function_body(source, "repeated_item_ptr"),
        )

        for name in (
            "repeated_list_bytes_batch",
            "repeated_tuple_bytes_batch",
            "repeated_fixed_list_bytes_batch",
            "repeated_fixed_tuple_bytes_batch",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("repeated_item_ptr(", body)
                self.assertNotIn("PyList_GET_ITEM", body)
                self.assertNotIn("PyTuple_GET_ITEM", body)

    def test_fixed_spsc_ring_single_put_from_ptr_is_not_batch_wrapper(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        body = _rust_function_body(source, "try_put_from_ptr")

        self.assertNotIn("try_put_many_from_ptr_nonempty", body)
        self.assertIn("copy_nonoverlapping", body)
        self.assertIn("self.enqueue_pos.store", body)
        self.assertIn(".enqueue_pos", body)

    def test_fixed_spsc_single_record_paths_cache_layout_metadata(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        for name in ("try_put_from_ptr", "try_get_into_ptr"):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let record_size = self.layout.record_size;", body)
                self.assertIn("let payload_offset = self.layout.payload_offset;", body)
                self.assertIn("let capacity_usize = self.layout.capacity;", body)
                self.assertIn("let capacity = capacity_usize as u64;", body)
                self.assertIn("let capacity_mask = self.layout.capacity_mask;", body)
                self.assertEqual(body.count("self.layout.record_size"), 1)
                self.assertIn("let payload_base = base.add(payload_offset);", body)
                self.assertIn("payload_base.add(index * record_size)", body)
                self.assertNotIn(
                    "payload_ptr_from_parts(base, payload_offset, record_size, index)",
                    body,
                )
                self.assertNotIn("payload_ptr(self.base(), &self.layout, index)", body)

    def test_fixed_spsc_raw_paths_reuse_base_for_closed_check(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        for name in (
            "try_put_from_ptr",
            "try_put_many_from_ptr_nonempty",
            "try_put_many_from_ptr_array_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_get_many_into_ptr_nonempty",
            "try_get_into_ptr",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertIn("let header = unsafe { header_ptr(base) };", body)
                self.assertIn("is_closed_header(header)", body)
                self.assertNotIn("self.is_closed()", body)
                self.assertNotIn("self.base()", body_after_base)

    def test_fixed_spsc_ring_availability_uses_cached_capacity(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        for name, helper, header_expr, cursor, requested, expects_claim_count in (
            ("try_put_from_ptr", "available_for_put", "header", "enqueue_pos", "1", False),
            (
                "try_put_many_from_ptr_nonempty",
                "available_for_put",
                "header",
                "enqueue_pos",
                "max_messages",
                True,
            ),
            (
                "try_put_many_from_ptr_array_nonempty",
                "available_for_put",
                "header",
                "enqueue_pos",
                "max_messages",
                True,
            ),
            (
                "try_put_many_repeated_from_ptr_nonempty",
                "available_for_put",
                "header",
                "enqueue_pos",
                "max_messages",
                True,
            ),
            (
                "try_claim_get",
                "available_for_get",
                "ptrs.header_ptr()",
                "dequeue_pos",
                "1",
                False,
            ),
            (
                "try_claim_get_many_nonempty",
                "available_for_get",
                "ptrs.header_ptr()",
                "dequeue_pos",
                "max_messages",
                True,
            ),
            (
                "try_get_many_into_ptr_nonempty",
                "available_for_get",
                "header",
                "dequeue_pos",
                "max_messages",
                True,
            ),
            ("try_get_into_ptr", "available_for_get", "header", "dequeue_pos", "1", False),
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                compact_body = "".join(body.split())
                expected_call = "".join(
                    f"self.{helper}({header_expr}, {cursor}, {requested}, capacity, capacity_usize".split()
                )
                old_call = "".join(f"self.{helper}({cursor}, {requested}".split())

                self.assertIn("let capacity_usize = self.layout.capacity;", body)
                self.assertIn("let capacity = capacity_usize as u64;", body)
                self.assertIn(expected_call, compact_body)
                self.assertNotIn(old_call, compact_body)
                if expects_claim_count:
                    self.assertTrue(
                        "let claim_count = available;" in body
                        or "count: available" in body
                    )
                    self.assertNotIn("max_messages.min(available)", body)
                    self.assertNotIn(".min(capacity_usize)", body)

        for helper in ("available_for_put", "available_for_get"):
            with self.subTest(helper=helper):
                body = _rust_function_body(source, helper)
                signature_start = source.rindex(f"fn {helper}", 0, source.index(body))
                signature = source[signature_start : source.index("{", signature_start)]

                self.assertIn("capacity: u64", signature)
                self.assertIn("capacity_usize: usize", signature)
                self.assertNotIn("self.layout.capacity", body)

    def test_fixed_spsc_availability_refresh_reuses_cached_header_pointer(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        for name, helper, header_expr in (
            ("try_put_from_ptr", "available_for_put", "header"),
            ("try_put_many_from_ptr_nonempty", "available_for_put", "header"),
            ("try_put_many_from_ptr_array_nonempty", "available_for_put", "header"),
            ("try_put_many_repeated_from_ptr_nonempty", "available_for_put", "header"),
            ("try_claim_get", "available_for_get", "ptrs.header_ptr()"),
            ("try_claim_get_many_nonempty", "available_for_get", "ptrs.header_ptr()"),
            ("try_get_many_into_ptr_nonempty", "available_for_get", "header"),
            ("try_get_into_ptr", "available_for_get", "header"),
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                compact_body = "".join(body.split())
                expected_call = "".join(f"self.{helper}({header_expr},".split())

                self.assertIn(expected_call, compact_body)

        for helper, refresh in (
            ("available_for_put", "refresh_cached_dequeue_pos"),
            ("available_for_get", "refresh_cached_enqueue_pos"),
        ):
            with self.subTest(helper=helper):
                body = _rust_function_body(source, helper)
                signature_start = source.rindex(f"fn {helper}", 0, source.index(body))
                signature = source[signature_start : source.index("{", signature_start)]

                self.assertIn("header: *mut Header", signature)
                self.assertIn(f"self.{refresh}(header)", body)
                self.assertNotIn(f"self.{refresh}()", body)

        for name, field in (
            ("refresh_cached_dequeue_pos", "dequeue_pos"),
            ("refresh_cached_enqueue_pos", "enqueue_pos"),
        ):
            with self.subTest(refresh=name):
                body = _rust_function_body(source, name)
                signature_start = source.rindex(f"fn {name}", 0, source.index(body))
                signature = source[signature_start : source.index("{", signature_start)]

                self.assertIn("header: *mut Header", signature)
                self.assertIn(f"(*header).{field}.value.load(Ordering::Acquire)", body)
                self.assertNotIn("self.header()", body)

    def test_spsc_availability_helpers_return_requested_capped_counts(self) -> None:
        for path in ("spsc_ring.rs", "fixed_spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                put_helper = _rust_function_body(source, "available_for_put")
                get_helper = _rust_function_body(source, "available_for_get")

                self.assertIn("requested.min(capacity_usize)", put_helper)
                self.assertIn("requested.min(capacity_usize)", get_helper)
                self.assertIn(".min(requested)", put_helper)
                self.assertIn(".min(requested)", get_helper)
                self.assertNotIn("(capacity - used) as usize\n    }", put_helper)
                self.assertIn("debug_assert!(available <= capacity);", get_helper)
                self.assertIn("(available as usize).min(requested)", get_helper)
                self.assertNotIn("available.min(capacity)", get_helper)

                for name in (
                    "try_put_many_from_ptr_nonempty",
                    "try_put_many_from_ptr_array_nonempty",
                    "try_put_many_repeated_from_ptr_nonempty",
                    "try_get_many_into_ptr_nonempty",
                ):
                    if name not in source:
                        continue
                    with self.subTest(path=path, name=name):
                        body = _rust_function_body(source, name)

                        self.assertNotIn("max_messages.min(available)", body)
                        self.assertNotIn(".min(capacity_usize)", body)
                        self.assertRegex(
                            body,
                            r"let (claim_count|loaded_count|max_claim) = available;",
                        )

    def test_spsc_availability_helpers_use_shared_refresh_predicates(self) -> None:
        for path in ("spsc_ring.rs", "fixed_spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                requested_helper = _rust_function_body(source, "requested_batch_size")
                put_predicate = _rust_function_body(source, "put_availability_needs_refresh")
                get_predicate = _rust_function_body(source, "get_availability_needs_refresh")
                put_helper = _rust_function_body(source, "available_for_put")
                get_helper = _rust_function_body(source, "available_for_get")

                self.assertIn("debug_assert!((requested as u64) <= capacity);", requested_helper)
                self.assertIn("requested as u64", requested_helper)
                self.assertNotIn(".min(capacity)", requested_helper)
                self.assertIn(
                    "let desired = requested_batch_size(requested, capacity);",
                    put_predicate,
                )
                self.assertIn(
                    "let desired = requested_batch_size(requested, capacity);",
                    get_predicate,
                )
                self.assertIn(
                    "put_availability_needs_refresh(used, capacity, requested)",
                    put_helper,
                )
                self.assertIn(
                    "get_availability_needs_refresh(available, capacity, requested)",
                    get_helper,
                )
                self.assertNotIn("let desired = requested as u64;", put_helper)
                self.assertNotIn("let desired = requested as u64;", get_helper)
                self.assertNotIn("capacity.saturating_sub(used) < desired", put_helper)
                self.assertNotIn("available < desired", get_helper)

    def test_fixed_spsc_claim_paths_reuse_claim_pointers_for_closed_check(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        for name in ("try_claim_get", "try_claim_get_many_nonempty"):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let ptrs = self.claim_pointers();", body)
                self.assertIn("is_closed_header(ptrs.header_ptr())", body)
                self.assertNotIn("self.is_closed()", body)
                self.assertIn("ptrs,", body)

    def test_fixed_spsc_copy_helpers_cache_layout_metadata(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        for name in (
            "copy_records_into_ring",
            "copy_records_from_ptr_array",
            "copy_repeated_record_into_ring",
            "copy_records_from_ring",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let record_size = layout.record_size;", body)
                self.assertIn("let payload_offset = layout.payload_offset;", body)
                self.assertIn("let capacity_usize = layout.capacity;", body)
                self.assertIn("let capacity = capacity_usize as u64;", body)
                self.assertIn("let capacity_mask = layout.capacity_mask;", body)
                self.assertNotIn("capacity as usize", body)
                self.assertNotIn("payload_ptr(base, layout", body)

    def test_fixed_spsc_copy_helpers_are_forced_inline(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        for name in (
            "copy_records_into_ring",
            "copy_records_from_ptr_array",
            "copy_repeated_record_into_ring",
            "fill_repeated_records",
            "copy_records_from_ring",
        ):
            with self.subTest(name=name):
                marker = f"unsafe fn {name}"
                start = source.index(marker)
                prefix = source[max(0, start - 64) : start]

                self.assertIn("#[inline(always)]", prefix)

    def test_fixed_spsc_hot_paths_do_not_recheck_impossible_zero_record_size(
        self,
    ) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()

        self.assertIn('return Err("record_size must be greater than 0"', source)
        for name in (
            "try_get_into_ptr",
            "copy_records_into_ring",
            "copy_records_from_ptr_array",
            "copy_repeated_record_into_ring",
            "fill_repeated_records",
            "copy_records_from_ring",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertNotIn("record_size == 0", body)
                self.assertNotIn("record_size > 0", body)

    def test_fixed_spsc_batch_paths_cache_base_pointer(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_from_ptr_array_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_get_many_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertNotIn("self.base()", body_after_base)
                self.assertNotIn("self.header()", body)
                self.assertIn("header_ptr(base)", body)

    def test_fixed_spsc_claimed_slice_paths_cache_layout_metadata(self) -> None:
        source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()
        single_start = source.index("impl FixedSpscClaimedRecord")
        single_end = source.index("impl Drop for FixedSpscClaimedRecord", single_start)
        many_start = source.index("impl FixedSpscClaimedRecords")
        many_end = source.index("fn release", many_start)
        cases = (
            (
                "single",
                _rust_function_body(source[single_start:single_end], "as_slice"),
                False,
            ),
            (
                "many",
                _rust_function_body(source[many_start:many_end], "as_slice"),
                True,
            ),
        )
        for name, body, wraps in cases:
            with self.subTest(name=name):
                self.assertIn("self.ptrs.record_size", body)
                self.assertIn("payload_base_ptr()", body)
                self.assertNotIn("self.ptrs.payload_offset", body)
                self.assertNotIn("payload_ptr_from_parts(", body)
                self.assertNotIn("self.ring.layout", body)
                self.assertNotIn("payload_ptr(self.ring.base(), &self.ring.layout", body)
                if wraps:
                    self.assertIn("self.ptrs.capacity", body)
                    self.assertIn("self.ptrs.capacity_mask", body)

    def test_one_message_put_many_from_uses_single_record_loop(self) -> None:
        expected_helper = {
            "queue.rs": "put_from_ptr_loop",
            "spsc_queue.rs": "put_from_ptr_loop",
            "fixed_queue.rs": "put_fixed_loop",
            "fixed_spsc_queue.rs": "put_from_ptr_loop",
        }
        for path, helper in expected_helper.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                for name in ("put_many_from", "put_many_from_bytes"):
                    body = _rust_function_body(source, name)

                    self.assertIn("max_messages == 1", body, name)
                    self.assertIn(helper, body, name)

    def test_one_message_put_many_from_validates_one_record_before_batch_len(
        self,
    ) -> None:
        required_len_marker = {
            "queue.rs": "let required_len = payload_size",
            "spsc_queue.rs": "let required_len = payload_size",
            "fixed_queue.rs": "let required_len = required_len_from_record_size(record_size, max_messages)",
            "fixed_spsc_queue.rs": "let required_len = required_len_from_record_size(record_size, max_messages)",
        }
        single_record_len_check = {
            ("queue.rs", "put_many_from"): "buffer_len < payload_size",
            ("queue.rs", "put_many_from_bytes"): "data_len < payload_size",
            ("spsc_queue.rs", "put_many_from"): "buffer_len < payload_size",
            ("spsc_queue.rs", "put_many_from_bytes"): "data_len < payload_size",
            ("fixed_queue.rs", "put_many_from"): "buffer_len < record_size",
            ("fixed_queue.rs", "put_many_from_bytes"): "data_len < record_size",
            ("fixed_spsc_queue.rs", "put_many_from"): "buffer_len < record_size",
            ("fixed_spsc_queue.rs", "put_many_from_bytes"): "data_len < record_size",
        }
        for path, batch_marker in required_len_marker.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                for name in ("put_many_from", "put_many_from_bytes"):
                    body = _rust_function_body(source, name)

                    self.assertLess(
                        body.index("if max_messages == 1"),
                        body.index(batch_marker),
                        name,
                    )
                    self.assertIn(single_record_len_check[(path, name)], body, name)

    def test_one_message_put_many_repeated_uses_single_record_loop(self) -> None:
        expected_helper = {
            "queue.rs": "put_from_ptr_loop",
            "spsc_queue.rs": "put_from_ptr_loop",
            "fixed_queue.rs": "put_fixed_loop",
            "fixed_spsc_queue.rs": "put_from_ptr_loop",
        }
        for path, helper in expected_helper.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many_repeated")

                self.assertIn("count == 1", body)
                self.assertIn(helper, body)

    def test_one_message_put_many_uses_single_record_loop(self) -> None:
        expected_helper = {
            "queue.rs": "put_from_ptr_loop",
            "spsc_queue.rs": "put_from_ptr_loop",
            "fixed_queue.rs": "put_fixed_loop",
            "fixed_spsc_queue.rs": "put_from_ptr_loop",
        }
        for path, helper in expected_helper.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many")

                self.assertIn("count == 1", body)
                self.assertIn(helper, body)

    def test_one_message_get_many_uses_single_record_claim_loop(self) -> None:
        expected_helper = {
            "queue.rs": "get_claim_loop",
            "spsc_queue.rs": "get_claim_loop",
            "fixed_queue.rs": "get_fixed_claim_loop",
            "fixed_spsc_queue.rs": "get_claim_loop",
        }
        for path, helper in expected_helper.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "get_many")

                self.assertIn("max_messages == 1", body)
                self.assertIn(helper, body)

    def test_shared_queue_get_many_allocates_after_claim_count_is_known(self) -> None:
        source = (ROOT / "src" / "queue.rs").read_text()
        body = _rust_function_body(source, "get_many")

        self.assertNotIn("Vec::with_capacity(max_messages)", body)
        self.assertIn("Vec::with_capacity(count)", body)
        self.assertLess(
            body.index("let claim = py"),
            body.index("Vec::with_capacity(count)"),
        )

    def test_get_many_caches_claim_len_for_allocation_and_loop(self) -> None:
        for path in (
            "queue.rs",
            "spsc_queue.rs",
            "fixed_queue.rs",
            "fixed_spsc_queue.rs",
        ):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "get_many")

                self.assertIn("let count = claim.len();", body)
                self.assertIn("Vec::with_capacity(count)", body)
                self.assertIn("for index in 0..count", body)
                self.assertLess(
                    body.index("let count = claim.len();"),
                    body.index("Vec::with_capacity(count)"),
                )

    def test_fixed_batch_receive_loops_dispatch_full_slot_path_before_loop(
        self,
    ) -> None:
        cases = {
            "queue.rs": (("get_many_fixed_into_count_unchecked_loop", False),),
            "spsc_queue.rs": (("get_many_fixed_into_count_unchecked_loop", True),),
        }
        for path, methods in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, uses_helper in methods:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    while_index = body.index("while ")
                    loop_body = body[while_index:]

                    before_loop = body[:while_index]

                    self.assertIn("let full_slot_records =", before_loop)
                    if uses_helper:
                        self.assertIn("use_full_slot_copy_path(", before_loop)
                    self.assertIn("if full_slot_records {", before_loop)
                    self.assertIn(
                        "return self.get_many_fixed_full_slots_into_count_unchecked_loop(",
                        before_loop,
                    )
                    self.assertNotIn("if full_slot_records", loop_body)
                    self.assertNotIn("try_get_many_full_slots_into_ptr", loop_body)
                    self.assertIn("try_get_many_fixed_into_ptr_unchecked", loop_body)
                    self.assertNotIn("use_full_slot_copy_path(", loop_body)
                    self.assertNotIn("self.ring.slot_size()", loop_body)

    def test_fixed_batch_full_slot_receive_helpers_only_call_full_slot_ring_path(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(
                    source, "get_many_fixed_full_slots_into_count_unchecked_loop"
                )

                self.assertIn("try_get_many_full_slots_into_ptr", body)
                self.assertNotIn("try_get_many_fixed_into_ptr_unchecked", body)
                self.assertNotIn("if full_slot_records", body)
                self.assertIn("TryGetManyFixedInto::Loaded(loaded) => {", body)

    def test_full_slot_copy_decision_uses_inline_predicate(self) -> None:
        cases = {
            "queue.rs": (
                "put_many_from_loop",
                "put_many_repeated_loop",
                "get_many_fixed_into_count_unchecked_loop",
            ),
            "spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_repeated_loop",
                "get_many_fixed_into_count_unchecked_loop",
            ),
        }

        for path, names in cases.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                helper = _rust_function_body(source, "use_full_slot_copy_path")

                self.assertIn("payload_size == slot_size", helper)
                self.assertNotIn("remaining", helper)
                self.assertNotIn("> 0", helper)

                for name in names:
                    with self.subTest(path=path, name=name):
                        body = _rust_function_body(source, name)
                        before_loop = body[: body.index("while remaining > 0")]

                        self.assertIn(
                            "use_full_slot_copy_path(payload_size, slot_size)",
                            before_loop,
                        )
                        self.assertNotIn(
                            "use_full_slot_copy_path(payload_size, slot_size, max_messages)",
                            before_loop,
                        )

    def test_spsc_producer_split_claims_trust_nonzero_capacity(self) -> None:
        layout_source = (ROOT / "src" / "layout.rs").read_text()
        fixed_layout_source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()

        self.assertIn('return Err("capacity must be greater than 0"', layout_source)
        self.assertIn(
            'return Err("capacity must be greater than 0"', fixed_layout_source
        )

        cases = {
            "spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_full_slots_from_loop",
                "put_many_payloads_loop",
                "put_many_full_slot_ptrs_loop",
                "put_many_repeated_loop",
                "put_many_repeated_full_slots_loop",
            ),
            "fixed_spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    before_loop = body[: body.index("while remaining > 0")]

                    self.assertIn("let capacity = self.ring.capacity();", before_loop)
                    self.assertIn(
                        "let split_full_capacity_claims = block && max_messages >= capacity;",
                        before_loop,
                    )
                    self.assertNotIn("capacity > 0", before_loop)

    def test_spsc_producer_loops_hoist_split_claim_size(self) -> None:
        cases = {
            "spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_full_slots_from_loop",
                "put_many_payloads_loop",
                "put_many_full_slot_ptrs_loop",
                "put_many_repeated_loop",
                "put_many_repeated_full_slots_loop",
            ),
            "fixed_spsc_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    loop_start = body.index("while remaining > 0")
                    before_loop = body[:loop_start]
                    loop_body = body[loop_start:]

                    self.assertIn("let split_claim_size =", before_loop)
                    self.assertIn("(capacity / 2).max(1)", before_loop)
                    self.assertIn(
                        "producer_request_size(remaining, capacity, split_claim_size)",
                        loop_body,
                    )
                    self.assertNotIn("capacity / 2", loop_body)
                    self.assertNotIn(".max(1)", loop_body)
                    self.assertNotIn("split_full_capacity_claims", loop_body)

    def test_fixed_spsc_producer_loops_try_single_batch_before_retry_loop(
        self,
    ) -> None:
        expected_calls = {
            "put_many_from_loop": "try_put_many_from_ptr_nonempty(source, max_messages)",
            "put_many_ptr_array_loop": (
                "try_put_many_from_ptr_array_nonempty(source_ptrs, max_messages)"
            ),
            "put_many_repeated_loop": (
                "try_put_many_repeated_from_ptr_nonempty(source, max_messages)"
            ),
        }
        source = (ROOT / "src" / "fixed_spsc_queue.rs").read_text()
        for name, ring_call in expected_calls.items():
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                split_start = body.index("let split_full_capacity_claims")
                before_split = body[:split_start]
                compact_before_split = "".join(before_split.split()).replace(",)", ")")
                compact_ring_call = "".join(ring_call.split())

                self.assertIn("if !block || max_messages < capacity {", before_split)
                self.assertIn(compact_ring_call, compact_before_split)
                self.assertIn("if remaining == 0 {", before_split)
                self.assertIn("return Ok(max_messages);", before_split)

        from_body = _rust_function_body(source, "put_many_from_loop")
        self.assertIn(
            "source = unsafe { source.add(count * record_size) };",
            from_body[: from_body.index("let split_full_capacity_claims")],
        )
        ptr_array_body = _rust_function_body(source, "put_many_ptr_array_loop")
        self.assertIn(
            "source_ptrs = unsafe { source_ptrs.add(count) };",
            ptr_array_body[: ptr_array_body.index("let split_full_capacity_claims")],
        )

    def test_variable_spsc_producer_loops_try_single_batch_before_retry_loop(
        self,
    ) -> None:
        expected_calls = {
            "put_many_from_loop": (
                "try_put_many_from_ptr_nonempty(source, payload_size, max_messages)"
            ),
            "put_many_full_slots_from_loop": (
                "try_put_many_full_slots_from_ptr_nonempty(source, max_messages)"
            ),
            "put_many_payloads_loop": (
                "try_put_many_from_payloads_nonempty(payloads, max_messages)"
            ),
            "put_many_full_slot_ptrs_loop": (
                "try_put_many_full_slots_from_ptr_array_nonempty(source_ptrs, max_messages)"
            ),
            "put_many_repeated_loop": (
                "try_put_many_repeated_from_ptr_nonempty(source, payload_size, max_messages)"
            ),
            "put_many_repeated_full_slots_loop": (
                "try_put_many_repeated_full_slots_from_ptr_nonempty(source, max_messages)"
            ),
        }
        source = (ROOT / "src" / "spsc_queue.rs").read_text()
        for name, ring_call in expected_calls.items():
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                split_start = body.index("let split_full_capacity_claims")
                before_split = body[:split_start]
                compact_before_split = "".join(before_split.split()).replace(",)", ")")
                compact_ring_call = "".join(ring_call.split())

                self.assertIn("if !block || max_messages < capacity {", before_split)
                self.assertIn(compact_ring_call, compact_before_split)
                self.assertIn("if remaining == 0 {", before_split)
                self.assertIn("return Ok(max_messages);", before_split)

        source_update_by_loop = {
            "put_many_from_loop": "source = unsafe { source.add(count * payload_size) };",
            "put_many_full_slots_from_loop": "source = unsafe { source.add(count * slot_size) };",
            "put_many_payloads_loop": "payloads = unsafe { payloads.add(count) };",
            "put_many_full_slot_ptrs_loop": "source_ptrs = unsafe { source_ptrs.add(count) };",
        }
        for name, source_update in source_update_by_loop.items():
            with self.subTest(name=name, update=source_update):
                body = _rust_function_body(source, name)

                self.assertIn(
                    source_update,
                    body[: body.index("let split_full_capacity_claims")],
                )

    def test_variable_put_many_from_loop_dispatches_full_slot_path_before_retry_loop(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many_from_loop")
                loop_start = body.index("while remaining > 0")
                before_loop = body[:loop_start]
                loop_body = body[loop_start:]
                full_slot_loop = _rust_function_body(
                    source,
                    "put_many_full_slots_from_loop",
                )

                self.assertIn("let full_slot_records =", before_loop)
                self.assertIn("if full_slot_records {", before_loop)
                self.assertIn("self.put_many_full_slots_from_loop(", before_loop)
                self.assertNotIn("if full_slot_records", loop_body)
                self.assertNotIn("try_put_many_full_slots_from_ptr_nonempty", loop_body)
                self.assertIn("try_put_many_from_ptr_nonempty(source, payload_size, request)", loop_body)

                self.assertIn("try_put_many_full_slots_from_ptr_nonempty(source, request)", full_slot_loop)
                self.assertIn("source = unsafe { source.add(count * slot_size) };", full_slot_loop)
                self.assertNotIn("try_put_many_from_ptr_nonempty", full_slot_loop)

    def test_variable_put_many_repeated_loop_dispatches_full_slot_path_before_retry_loop(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "put_many_repeated_loop")
                loop_start = body.index("while remaining > 0")
                before_loop = body[:loop_start]
                loop_body = body[loop_start:]
                full_slot_loop = _rust_function_body(
                    source,
                    "put_many_repeated_full_slots_loop",
                )

                self.assertIn("let full_slot_records =", before_loop)
                self.assertIn("if full_slot_records {", before_loop)
                self.assertIn("self.put_many_repeated_full_slots_loop(", before_loop)
                self.assertNotIn("if full_slot_records", loop_body)
                self.assertNotIn("try_put_many_repeated_full_slots_from_ptr_nonempty", loop_body)
                self.assertIn(
                    "try_put_many_repeated_from_ptr_nonempty(source, payload_size, request)",
                    loop_body,
                )

                self.assertIn(
                    "try_put_many_repeated_full_slots_from_ptr_nonempty(source, request)",
                    full_slot_loop,
                )
                self.assertNotIn("try_put_many_repeated_from_ptr_nonempty", full_slot_loop)

    def test_spsc_ring_copy_helpers_cache_layout_metadata(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "copy_packed_records_into_slots",
            "copy_full_slot_records_into_slots",
            "copy_packed_records_from_slots_unchecked",
            "copy_full_slot_records_from_slots_unchecked",
            "copy_repeated_full_slot_records_into_slots",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slot_size = layout.slot_size;", body)
                self.assertIn("let payload_offset = layout.payload_offset;", body)
                self.assertIn("let capacity_usize = layout.capacity;", body)
                self.assertIn("let capacity = capacity_usize as u64;", body)
                self.assertIn("let capacity_mask = layout.capacity_mask;", body)
                self.assertNotIn("capacity as usize", body)
                self.assertNotIn("payload_ptr(base, layout", body)

    def test_spsc_ring_batch_send_paths_cache_base_pointer(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertNotIn("self.base()", body_after_base)
                self.assertNotIn("(*self.header())", body)
                self.assertNotIn("slot_meta_ptr(self.base(), &self.layout, index)", body)
                self.assertNotIn("payload_ptr(self.base(), &self.layout, index)", body)
                self.assertIn("header_ptr(base, &self.layout)", body)

    def test_spsc_ring_batch_send_paths_cache_slot_metadata_offset(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slots_offset = self.layout.slots_offset;", body)
                self.assertIn("let slots_base = base.add(slots_offset) as *mut SlotMeta;", body)
                if name in (
                    "try_get_many_fixed_into_ptr_unchecked_nonempty",
                    "try_get_many_full_slots_into_ptr_nonempty",
                    "try_put_many_repeated_full_slots_from_ptr_nonempty",
                    "try_put_many_full_slots_from_ptr_nonempty",
                ):
                    self.assertRegex(
                        body,
                        r"(release_claimed_sequences|publish_claimed_full_slots)\(",
                    )
                else:
                    self.assertIn("slots_base.add(index)", body)
                self.assertNotIn("slot_meta_ptr_from_parts(base, slots_offset, index)", body)
                self.assertNotIn("slot_meta_ptr(base, &self.layout, index)", body)

    def test_shared_ring_batch_send_paths_cache_base_pointer(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_array_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertNotIn("self.base()", body_after_base)
                self.assertNotIn("self.header()", body)
                self.assertNotIn("slot_meta_ptr(self.base(), &self.layout, index)", body)
                self.assertNotIn("payload_ptr(self.base(), &self.layout, index)", body)
                self.assertIn("header_ptr(base, &self.layout)", body)

    def test_shared_ring_batch_send_paths_cache_slot_metadata_offset(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_array_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slots_offset = self.layout.slots_offset;", body)
                self.assertIn("let slots_base = base.add(slots_offset) as *mut SlotMeta;", body)
                self.assertIn("slots_base.add(index)", body)
                self.assertNotIn("slot_meta_ptr_from_parts(base, slots_offset, index)", body)
                self.assertNotIn("slot_meta_ptr(base, &self.layout, index)", body)

    def test_shared_ring_batch_paths_cache_capacity_word(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_many_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_array_nonempty",
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
            "try_get_many_claim_nonempty",
            "try_get_many_fixed_claim_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let capacity_usize = self.layout.capacity;", body)
                self.assertIn("let capacity = capacity_usize as u64;", body)
                self.assertIn("let max_claim = max_messages.min(capacity_usize);", body)
                self.assertNotIn("max_messages.min(self.layout.capacity)", body)

    def test_spsc_ring_batch_receive_paths_cache_base_pointer(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertNotIn("self.base()", body_after_base)
                self.assertNotIn("(*self.header())", body)
                self.assertNotIn("slot_meta_ptr(self.base(), &self.layout, index)", body)
                self.assertNotIn("payload_ptr(self.base(), &self.layout, index)", body)
                self.assertIn("header_ptr(base, &self.layout)", body)

    def test_spsc_ring_batch_receive_paths_cache_slot_metadata_offset(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slots_offset = self.layout.slots_offset;", body)
                self.assertIn("let slots_base = base.add(slots_offset) as *mut SlotMeta;", body)
                if name in (
                    "try_get_many_fixed_into_ptr_unchecked_nonempty",
                    "try_get_many_full_slots_into_ptr_nonempty",
                ):
                    self.assertIn("release_claimed_sequences(", body)
                else:
                    self.assertIn("slots_base.add(index)", body)
                self.assertNotIn("slot_meta_ptr_from_parts(base, slots_offset, index)", body)
                self.assertNotIn("slot_meta_ptr(base, &self.layout, index)", body)

    def test_spsc_variable_batch_receive_copy_loops_cache_payload_base_pointer(
        self,
    ) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let payload_base = base.add(payload_offset);", body)
                self.assertIn("payload_base.add(index * slot_size)", body)
                self.assertNotIn(
                    "payload_ptr_from_parts(base, payload_offset, slot_size, index)",
                    body,
                )

    def test_variable_batch_receive_delays_payload_offset_until_copy_setup(
        self,
    ) -> None:
        cases = {
            "ring.rs": (
                (
                    "try_get_many_into_ptr_nonempty",
                    ".compare_exchange_weak(pos, next_pos",
                ),
                (
                    "try_get_many_into_ptr_with_lengths",
                    ".compare_exchange_weak(pos, next_pos",
                ),
                (
                    "try_get_many_into_ptr_with_u64_lengths",
                    ".compare_exchange_weak(pos, next_pos",
                ),
            ),
            "spsc_ring.rs": (
                ("try_get_many_into_ptr_nonempty", "if available == 0"),
                ("try_get_many_into_ptr_with_lengths", "if available == 0"),
                ("try_get_many_into_ptr_with_u64_lengths", "if available == 0"),
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, ready_marker in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    ready_index = body.index(ready_marker)
                    before_ready = body[:ready_index]

                    self.assertNotIn(
                        "let payload_offset = self.layout.payload_offset;",
                        before_ready,
                    )
                    self.assertNotIn("let payload_base = base.add(payload_offset);", before_ready)

                    setup_index = body.index(
                        "let payload_offset = self.layout.payload_offset;",
                        ready_index,
                    )
                    copy_setup = body[
                        setup_index : body.index("let mut target_ptr = target;", setup_index)
                    ]

                    self.assertIn("let payload_offset = self.layout.payload_offset;", copy_setup)
                    self.assertIn("let payload_base = base.add(payload_offset);", copy_setup)

    def test_full_stride_batch_receive_delays_payload_offset_until_copy_setup(
        self,
    ) -> None:
        cases = {
            "ring.rs": (
                (
                    "try_get_many_full_stride_into_ptr_nonempty",
                    ".compare_exchange_weak(pos, next_pos",
                ),
                (
                    "try_get_many_full_stride_into_ptr_with_lengths_nonempty",
                    ".compare_exchange_weak(pos, next_pos",
                ),
                (
                    "try_get_many_full_stride_into_ptr_with_u64_lengths_nonempty",
                    ".compare_exchange_weak(pos, next_pos",
                ),
            ),
            "spsc_ring.rs": (
                ("try_get_many_full_stride_into_ptr_nonempty", "if available == 0"),
                (
                    "try_get_many_full_stride_into_ptr_with_lengths_nonempty",
                    "if available == 0",
                ),
                (
                    "try_get_many_full_stride_into_ptr_with_u64_lengths_nonempty",
                    "if available == 0",
                ),
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name, ready_marker in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    ready_index = body.index(ready_marker)
                    before_ready = body[:ready_index]

                    self.assertNotIn(
                        "let payload_offset = self.layout.payload_offset;",
                        before_ready,
                    )
                    self.assertNotIn("let payload_base = base.add(payload_offset);", before_ready)

                    setup_index = body.index(
                        "let payload_offset = self.layout.payload_offset;",
                        ready_index,
                    )
                    copy_setup = body[
                        setup_index : body.index("let mut target_ptr = target;", setup_index)
                    ]

                    self.assertIn("let payload_offset = self.layout.payload_offset;", copy_setup)
                    self.assertIn("let payload_base = base.add(payload_offset);", copy_setup)

    def test_spsc_checked_batch_receive_combines_prescan_and_copy(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn(
                    "let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);",
                    body,
                )
                checked_branch = _rust_blocks_after_marker(body, "if check_payload_size")[0]

                self.assertNotIn("let claim_count = if needs_payload_size_prescan", body)
                self.assertIn(
                    "std::ptr::copy_nonoverlapping(payload, target_ptr, len);",
                    checked_branch,
                )
                self.assertIn(
                    "slot.sequence.store(release_sequence, Ordering::Release);",
                    checked_branch,
                )
                self.assertIn("let copied = max_claim - remaining;", checked_branch)
                self.assertIn("return TryGetMany::Loaded(copied);", checked_branch)
                if name == "try_get_many_into_ptr_with_lengths":
                    self.assertIn("lengths_ptr.write(len);", checked_branch)
                elif name == "try_get_many_into_ptr_with_u64_lengths":
                    self.assertIn(
                        "std::ptr::write_unaligned(lengths_ptr as *mut u64, len as u64);",
                        checked_branch,
                    )

    def test_spsc_fixed_batch_receive_copy_loop_caches_payload_base_pointer(
        self,
    ) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        body = _rust_function_body(source, "try_get_many_fixed_into_ptr_unchecked_nonempty")
        helper = _rust_function_body(source, "copy_packed_records_from_slots_unchecked")

        self.assertIn("copy_packed_records_from_slots_unchecked(", body)
        self.assertIn("let payload_base = base.add(payload_offset);", helper)
        self.assertIn("payload_base.add(index * slot_size)", helper)
        self.assertNotIn(
            "payload_ptr_from_parts(base, payload_offset, slot_size, index)",
            helper,
        )

    def test_spsc_ring_batch_availability_uses_cached_capacity(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name, helper, header_expr, cursor in (
            (
                "try_put_many_from_ptr_nonempty",
                "available_for_put",
                "header",
                "enqueue_pos",
            ),
            (
                "try_put_many_repeated_from_ptr_nonempty",
                "available_for_put",
                "header",
                "enqueue_pos",
            ),
            (
                "try_put_many_repeated_full_slots_from_ptr_nonempty",
                "available_for_put",
                "header",
                "enqueue_pos",
            ),
            (
                "try_put_many_full_slots_from_ptr_nonempty",
                "available_for_put",
                "header",
                "enqueue_pos",
            ),
            (
                "try_put_many_from_payloads_nonempty",
                "available_for_put",
                "header",
                "enqueue_pos",
            ),
            (
                "try_get_many_claim_nonempty",
                "available_for_get",
                "ptrs.header_ptr()",
                "dequeue_pos",
            ),
            (
                "try_get_many_into_ptr_nonempty",
                "available_for_get",
                "header",
                "dequeue_pos",
            ),
            (
                "try_get_many_into_ptr_with_lengths",
                "available_for_get",
                "header",
                "dequeue_pos",
            ),
            (
                "try_get_many_into_ptr_with_u64_lengths",
                "available_for_get",
                "header",
                "dequeue_pos",
            ),
            (
                "try_get_many_fixed_into_ptr_unchecked_nonempty",
                "available_for_get",
                "header",
                "dequeue_pos",
            ),
            (
                "try_get_many_full_slots_into_ptr_nonempty",
                "available_for_get",
                "header",
                "dequeue_pos",
            ),
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                compact_body = "".join(body.split())
                expected_call = "".join(
                    f"self.{helper}({header_expr}, {cursor}, max_messages, capacity, capacity_usize".split()
                )
                old_call = "".join(f"self.{helper}({cursor}, max_messages".split())

                self.assertIn("let capacity_usize = self.layout.capacity;", body)
                self.assertIn("let capacity = capacity_usize as u64;", body)
                self.assertIn(expected_call, compact_body)
                self.assertRegex(body, r"let (claim_count|max_claim) = available;")
                self.assertNotIn("max_messages.min(available)", body)
                self.assertNotIn(old_call, compact_body)
                self.assertNotIn(".min(self.layout.capacity)", body)

        for helper in ("available_for_put", "available_for_get"):
            with self.subTest(helper=helper):
                body = _rust_function_body(source, helper)
                signature_start = source.rindex(f"fn {helper}", 0, source.index(body))
                signature = source[signature_start : source.index("{", signature_start)]

                self.assertIn("capacity: u64", signature)
                self.assertIn("capacity_usize: usize", signature)
                self.assertIn("requested.min(capacity_usize)", body)
                self.assertNotIn("self.layout.capacity", body)

    def test_spsc_availability_refresh_reuses_cached_header_pointer(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name, helper, header_expr in (
            ("try_put_many_from_ptr_nonempty", "available_for_put", "header"),
            ("try_put_many_repeated_from_ptr_nonempty", "available_for_put", "header"),
            ("try_put_many_repeated_full_slots_from_ptr_nonempty", "available_for_put", "header"),
            ("try_put_many_full_slots_from_ptr_nonempty", "available_for_put", "header"),
            ("try_put_many_from_payloads_nonempty", "available_for_put", "header"),
            ("try_get_many_claim_nonempty", "available_for_get", "ptrs.header_ptr()"),
            ("try_get_many_into_ptr_nonempty", "available_for_get", "header"),
            ("try_get_many_into_ptr_with_lengths", "available_for_get", "header"),
            ("try_get_many_into_ptr_with_u64_lengths", "available_for_get", "header"),
            ("try_get_many_fixed_into_ptr_unchecked_nonempty", "available_for_get", "header"),
            ("try_get_many_full_slots_into_ptr_nonempty", "available_for_get", "header"),
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                compact_body = "".join(body.split())
                expected_call = "".join(f"self.{helper}({header_expr},".split())

                self.assertIn(expected_call, compact_body)

        for helper, refresh in (
            ("available_for_put", "refresh_cached_dequeue_pos"),
            ("available_for_get", "refresh_cached_enqueue_pos"),
        ):
            with self.subTest(helper=helper):
                body = _rust_function_body(source, helper)
                signature_start = source.rindex(f"fn {helper}", 0, source.index(body))
                signature = source[signature_start : source.index("{", signature_start)]

                self.assertIn("header: *mut Header", signature)
                self.assertIn(f"self.{refresh}(header)", body)
                self.assertNotIn(f"self.{refresh}()", body)

        for name, field in (
            ("refresh_cached_dequeue_pos", "dequeue_pos"),
            ("refresh_cached_enqueue_pos", "enqueue_pos"),
        ):
            with self.subTest(refresh=name):
                body = _rust_function_body(source, name)
                signature_start = source.rindex(f"fn {name}", 0, source.index(body))
                signature = source[signature_start : source.index("{", signature_start)]

                self.assertIn("header: *mut Header", signature)
                self.assertIn(f"(*header).{field}.value.load(Ordering::Acquire)", body)
                self.assertNotIn("self.header()", body)

    def test_spsc_ring_raw_paths_reuse_base_for_closed_check(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in (
            "try_put_from_ptr",
            "try_put_full_slot_from_ptr",
            "try_put_many_from_ptr_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_claim_put",
            "try_get_claim",
            "try_get_many_claim_nonempty",
            "try_get_many_into_ptr_nonempty",
            "try_get_into_ptr",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_fixed_into_ptr_unchecked",
            "try_get_fixed_into_ptr",
            "try_get_many_full_slots_into_ptr_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertIn("let header = unsafe { header_ptr(base, &self.layout) };", body)
                self.assertIn("is_closed_header(header)", body)
                self.assertNotIn("self.is_closed()", body)
                self.assertNotIn("self.base()", body_after_base)

    def test_spsc_ring_claim_paths_reuse_cached_header_for_claim_pointers(self) -> None:
        source = (ROOT / "src" / "spsc_ring.rs").read_text()
        for name in ("try_claim_put", "try_get_claim", "try_get_many_claim_nonempty"):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("claim_pointers_from_base_header(base, header)", body)
                self.assertNotIn("claim_pointers_from_base(base)", body)
                self.assertNotIn("self.claim_pointers()", body)

    def test_shared_ring_batch_receive_paths_cache_base_pointer(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
            "try_get_many_claim_nonempty",
            "try_get_many_fixed_claim_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertNotIn("self.base()", body_after_base)
                self.assertNotIn("self.header()", body)
                self.assertNotIn("slot_meta_ptr(self.base(), &self.layout, index)", body)
                self.assertNotIn("payload_ptr(self.base(), &self.layout, index)", body)
                self.assertIn("header_ptr(base, &self.layout)", body)

    def test_shared_ring_batch_receive_paths_cache_slot_metadata_offset(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_many_full_slots_into_ptr_nonempty",
            "try_get_many_claim_nonempty",
            "try_get_many_fixed_claim_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slots_offset = self.layout.slots_offset;", body)
                self.assertIn("let slots_base = base.add(slots_offset) as *mut SlotMeta;", body)
                self.assertIn("slots_base.add(index)", body)
                self.assertNotIn("slot_meta_ptr_from_parts(base, slots_offset, index)", body)
                self.assertNotIn("slot_meta_ptr(base, &self.layout, index)", body)

    def test_shared_variable_batch_receive_copy_loops_cache_payload_base_pointer(
        self,
    ) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let payload_base = base.add(payload_offset);", body)
                self.assertIn("payload_base.add(index * slot_size)", body)
                self.assertNotIn(
                    "payload_ptr_from_parts(base, payload_offset, slot_size, index)",
                    body,
                )

    def test_invariant_size_batch_copy_loops_hoist_zero_length_checks(self) -> None:
        cases = {
            "ring.rs": (
                "try_put_many_from_ptr_nonempty",
                "try_put_many_repeated_from_ptr_nonempty",
            ),
            "spsc_ring.rs": (
                "try_put_many_from_ptr_nonempty",
                "try_put_many_repeated_from_ptr_nonempty",
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    loops = _rust_blocks_after_marker(body, "for _ in 0..claim_count")

                    self.assertGreater(len(loops), 0, name)
                    for loop_body in loops:
                        self.assertNotIn("if payload_size > 0", loop_body)

    def test_full_slot_paths_do_not_recheck_impossible_zero_slot_size(self) -> None:
        layout_source = (ROOT / "src" / "layout.rs").read_text()
        self.assertIn('return Err("slot_size must be greater than 0"', layout_source)

        for path in ("ring.rs", "spsc_ring.rs"):
            source = (ROOT / "src" / path).read_text()
            for name in (
                "try_put_full_slot_from_ptr",
                "try_put_many_full_slots_from_ptr_array_nonempty",
                "try_get_fixed_into_ptr",
            ):
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let slot_size = self.layout.slot_size;", body)
                    self.assertNotIn("if slot_size == 0", body)
                    self.assertNotIn("if slot_size > 0", body)

            for name in (
                "copy_full_slot_records_into_slots",
                "copy_full_slot_records_from_slots_unchecked",
                "copy_repeated_full_slot_records_into_slots",
            ):
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertIn("let slot_size = layout.slot_size;", body)
                    self.assertNotIn("if slot_size == 0", body)
                    self.assertNotIn("if slot_size > 0", body)

        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_fixed_from_ptr",
        ):
            with self.subTest(path="ring.rs", name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slot_size = self.layout.slot_size;", body)
                self.assertNotIn("if slot_size == 0", body)
                self.assertNotIn("if slot_size > 0", body)

        for name in (
            "copy_fixed_records_from_ptr_array",
        ):
            with self.subTest(path="ring.rs", name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slot_size = layout.slot_size;", body)
                self.assertNotIn("if slot_size == 0", body)
                self.assertNotIn("if slot_size > 0", body)

    def test_repeated_record_fillers_trust_nonzero_caller_invariants(self) -> None:
        layout_source = (ROOT / "src" / "layout.rs").read_text()
        fixed_layout_source = (ROOT / "src" / "fixed_spsc_ring.rs").read_text()

        self.assertIn('return Err("slot_size must be greater than 0"', layout_source)
        self.assertIn(
            'return Err("record_size must be greater than 0"', fixed_layout_source
        )

        for path in ("ring.rs", "spsc_ring.rs", "fixed_spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "fill_repeated_records")

                self.assertNotIn("record_size == 0", body)
                self.assertNotIn("record_size > 0", body)
                self.assertNotIn("if count == 0", body)

    def test_contiguous_copy_helpers_trust_nonzero_caller_counts(self) -> None:
        for path, helpers in (
            (
                "ring.rs",
                (
                    "copy_full_slot_records_into_slots",
                    "copy_full_slot_records_from_slots_unchecked",
                    "copy_fixed_records_from_ptr_array",
                    "copy_repeated_full_slot_records_into_slots",
                ),
            ),
            (
                "spsc_ring.rs",
                (
                    "copy_full_slot_records_into_slots",
                    "copy_full_slot_records_from_slots_unchecked",
                    "copy_repeated_full_slot_records_into_slots",
                ),
            ),
            (
                "fixed_spsc_ring.rs",
                (
                    "copy_records_into_ring",
                    "copy_records_from_ptr_array",
                    "copy_repeated_record_into_ring",
                    "copy_records_from_ring",
                ),
            ),
        ):
            source = (ROOT / "src" / path).read_text()
            for helper in helpers:
                with self.subTest(path=path, helper=helper):
                    body = _rust_function_body(source, helper)

                    self.assertIn("debug_assert_ne!(count, 0);", body)
                    self.assertNotIn("if count == 0", body)

    def test_packed_copy_helpers_trust_nonzero_caller_counts(self) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            source = (ROOT / "src" / path).read_text()
            for helper in (
                "copy_packed_records_into_slots",
                "copy_packed_records_from_slots_unchecked",
            ):
                with self.subTest(path=path, helper=helper):
                    body = _rust_function_body(source, helper)

                    self.assertIn("debug_assert_ne!(count, 0);", body)
                    self.assertIn("if payload_size == 0 {", body)
                    self.assertNotIn("count == 0", body)
                    self.assertNotIn("payload_size == 0 || count == 0", body)

    def test_shared_ring_raw_paths_reuse_base_for_closed_check(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_put_from_ptr",
            "try_put_full_slot_from_ptr",
            "try_put_many_from_ptr_nonempty",
            "try_put_many_full_slots_from_ptr_nonempty",
            "try_put_many_from_payloads_nonempty",
            "try_put_many_repeated_from_ptr_nonempty",
            "try_put_many_repeated_full_slots_from_ptr_nonempty",
            "try_put_many_fixed_from_ptr_nonempty",
            "try_put_many_fixed_repeated_from_ptr_nonempty",
            "try_put_fixed_from_ptr",
            "try_put_many_fixed_from_ptr_array_nonempty",
            "try_claim_put",
            "try_get",
            "try_get_many_into_ptr_nonempty",
            "try_get_into_ptr",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
            "try_get_many_fixed_into_ptr_unchecked_nonempty",
            "try_get_fixed_into_ptr_unchecked",
            "try_get_many_full_slots_into_ptr_nonempty",
            "try_get_fixed_into_ptr",
            "try_get_claim",
            "try_get_many_claim_nonempty",
            "try_get_fixed_claim",
            "try_get_many_fixed_claim_nonempty",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)
                body_after_base = body.replace("let base = self.base();", "", 1)

                self.assertIn("let base = self.base();", body)
                self.assertIn("let header = &*header_ptr(base, &self.layout);", body)
                self.assertIn("is_closed_header(header)", body)
                self.assertNotIn("self.is_closed()", body)
                self.assertNotIn("self.base()", body_after_base)

    def test_shared_ring_copy_helpers_cache_layout_metadata(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "copy_packed_records_into_slots",
            "copy_full_slot_records_into_slots",
            "copy_packed_records_from_slots_unchecked",
            "copy_full_slot_records_from_slots_unchecked",
            "copy_fixed_records_from_ptr_array",
            "copy_repeated_full_slot_records_into_slots",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("let slot_size = layout.slot_size;", body)
                self.assertIn("let payload_offset = layout.payload_offset;", body)
                self.assertIn("let capacity_usize = layout.capacity;", body)
                self.assertIn("let capacity = capacity_usize as u64;", body)
                self.assertIn("let capacity_mask = layout.capacity_mask;", body)
                self.assertNotIn("capacity as usize", body)
                self.assertNotIn("payload_ptr(base, layout", body)

    def test_variable_get_many_into_one_message_uses_single_record_copy_loop(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "get_many_into")

                self.assertIn("max_messages == 1", body)
                self.assertIn("get_into_ptr_loop", body)
                self.assertNotIn("get_many_into_u64_lengths_loop", body)

    def test_one_message_single_buffer_get_many_into_validates_one_record_before_batch_len(
        self,
    ) -> None:
        cases = {
            ("queue.rs", "get_many_into"): (
                "let required_len = target_stride",
                "buffer_len < target_stride",
            ),
            ("queue.rs", "get_many_into_count"): (
                "let required_len = target_stride",
                "buffer_len < target_stride",
            ),
            ("queue.rs", "get_many_into_packed_count"): (
                "let required_len = payload_size",
                "buffer_len < payload_size",
            ),
            ("queue.rs", "get_many_fixed_into_count_unchecked"): (
                "let required_len = payload_size",
                "buffer_len < payload_size",
            ),
            ("spsc_queue.rs", "get_many_into"): (
                "let required_len = target_stride",
                "buffer_len < target_stride",
            ),
            ("spsc_queue.rs", "get_many_into_count"): (
                "let required_len = target_stride",
                "buffer_len < target_stride",
            ),
            ("spsc_queue.rs", "get_many_into_packed_count"): (
                "let required_len = payload_size",
                "buffer_len < payload_size",
            ),
            ("spsc_queue.rs", "get_many_fixed_into_count_unchecked"): (
                "let required_len = payload_size",
                "buffer_len < payload_size",
            ),
            ("fixed_queue.rs", "get_many_fixed_into_count_unchecked_with_record_size"): (
                "let required_len = required_len_from_record_size(record_size, max_messages)",
                "buffer_len < record_size",
            ),
            ("fixed_spsc_queue.rs", "get_many_fixed_into_count_unchecked_with_record_size"): (
                "let required_len = required_len_from_record_size(record_size, max_messages)",
                "buffer_len < record_size",
            ),
        }
        for (path, name), (batch_marker, one_record_check) in cases.items():
            with self.subTest(path=path, name=name):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, name)

                self.assertLess(
                    body.index("if max_messages == 1"),
                    body.index(batch_marker),
                    name,
                )
                self.assertIn(one_record_check, body, name)

    def test_one_message_length_buffer_get_many_into_validates_one_record_before_batch_len(
        self,
    ) -> None:
        cases = {
            ("queue.rs", "get_many_into_lengths"): (
                "let required_len = target_stride",
                "buffer_len < target_stride",
            ),
            ("queue.rs", "get_many_fixed_into_lengths_unchecked"): (
                "let required_len = payload_size",
                "buffer_len < payload_size",
            ),
            ("spsc_queue.rs", "get_many_into_lengths"): (
                "let required_len = target_stride",
                "buffer_len < target_stride",
            ),
            ("spsc_queue.rs", "get_many_fixed_into_lengths_unchecked"): (
                "let required_len = payload_size",
                "buffer_len < payload_size",
            ),
            ("fixed_queue.rs", "get_many_into_lengths"): (
                "let required_len = required_len_from_record_size(record_size, max_messages)",
                "buffer_len < record_size",
            ),
            ("fixed_queue.rs", "get_many_fixed_into_lengths_unchecked"): (
                "let required_len = required_len_from_record_size(record_size, max_messages)",
                "buffer_len < record_size",
            ),
            ("fixed_spsc_queue.rs", "get_many_into_lengths"): (
                "let required_len = required_len_from_record_size(record_size, max_messages)",
                "buffer_len < record_size",
            ),
            ("fixed_spsc_queue.rs", "get_many_fixed_into_lengths_unchecked"): (
                "let required_len = required_len_from_record_size(record_size, max_messages)",
                "buffer_len < record_size",
            ),
        }
        for (path, name), (batch_marker, one_record_check) in cases.items():
            with self.subTest(path=path, name=name):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, name)
                branch_index = body.index("if max_messages == 1")

                self.assertLess(branch_index, body.index(batch_marker), name)
                self.assertLess(
                    branch_index,
                    body.index("let required_lengths_len = size_of::<u64>()"),
                    name,
                )
                self.assertIn(one_record_check, body, name)
                self.assertIn(
                    "WritableLengthBuffer::get(lengths, length_record_size)",
                    body,
                    name,
                )

    def test_variable_single_message_copy_into_count_methods_use_single_record_loop(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                for name in (
                    "get_many_into_lengths",
                    "get_many_into_packed_count",
                ):
                    body = _rust_function_body(source, name)

                    self.assertIn("max_messages == 1", body, name)
                    self.assertIn("get_into_ptr_loop", body, name)

    def test_variable_unchecked_fixed_single_message_copy_uses_unchecked_loop(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                for name in (
                    "get_many_fixed_into_count_unchecked",
                    "get_many_fixed_into_lengths_unchecked",
                ):
                    body = _rust_function_body(source, name)

                    self.assertIn("max_messages == 1", body, name)
                    self.assertIn("get_fixed_into_ptr_unchecked_loop", body, name)
                    self.assertNotIn("get_into_ptr_loop", body, name)

        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(
                    source, "try_get_fixed_into_ptr_unchecked"
                )

                self.assertIn("copy_nonoverlapping", body)
                self.assertIn("TryGetFixedInto::Loaded(payload_size)", body)
                self.assertNotIn("slot.len.load", body)

    def test_variable_unchecked_fixed_single_full_slot_receive_uses_full_slot_path(
        self,
    ) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "get_fixed_into_ptr_unchecked_loop")

                self.assertIn("payload_size == slot_size", body)
                self.assertNotIn("payload_size == self.ring.slot_size()", body)
                self.assertIn("try_get_fixed_into_ptr(target)", body)

        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_get_fixed_into_ptr")

                self.assertIn("copy_nonoverlapping", body)
                self.assertIn("TryGetFixedInto::Loaded(slot_size)", body)
                self.assertNotIn("payload_size", body)
                self.assertNotIn("slot.len.load", body)

    def test_variable_get_into_uses_single_record_copy_loop(self) -> None:
        for path in ("queue.rs", "spsc_queue.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                get_into = _rust_function_body(source, "get_into")
                get_many_into_count = _rust_function_body(source, "get_many_into_count")

                self.assertIn("get_into_ptr_loop", get_into)
                self.assertIn("max_messages == 1", get_many_into_count)
                self.assertIn("get_into_ptr_loop", get_many_into_count)

    def test_variable_ring_single_get_into_ptr_is_not_batch_wrapper(self) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_get_into_ptr")

                self.assertNotIn("try_get_many_into_ptr", body)
                self.assertIn("TryGetInto::Loaded", body)

    def test_variable_ring_single_get_into_ptr_skips_size_check_for_full_stride(
        self,
    ) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, "try_get_into_ptr")

                self.assertIn(
                    "let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);",
                    body,
                )
                self.assertIn("let checked_len = if check_payload_size {", body)
                self.assertIn("if len > target_stride {", body)
                self.assertNotIn("let check_payload_size = target_stride < slot_size;", body)
                self.assertNotIn("if check_payload_size && len > target_stride", body)

    def test_variable_ring_receive_uses_inline_payload_prescan_predicate(self) -> None:
        for path in ("ring.rs", "spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                helper_start = source.index("fn needs_payload_size_prescan(")
                helper = _rust_function_body(source, "needs_payload_size_prescan")
                before_helper = source[max(0, helper_start - 80) : helper_start]

                self.assertIn("#[inline(always)]", before_helper)
                self.assertIn("target_stride < slot_size", helper)

                for name in (
                    "try_get_many_into_ptr_nonempty",
                    "try_get_many_into_ptr_with_lengths",
                    "try_get_many_into_ptr_with_u64_lengths",
                    "try_get_into_ptr",
                ):
                    with self.subTest(path=path, name=name):
                        body = _rust_function_body(source, name)

                        self.assertIn(
                            "let check_payload_size = needs_payload_size_prescan(target_stride, slot_size);",
                            body,
                        )
                        self.assertNotIn(
                            "let check_payload_size = target_stride < slot_size;",
                            body,
                        )

    def test_shared_ring_batch_prescan_reuses_loaded_payload_len(self) -> None:
        source = (ROOT / "src" / "ring.rs").read_text()
        for name in (
            "try_get_many_into_ptr_nonempty",
            "try_get_many_into_ptr_with_lengths",
            "try_get_many_into_ptr_with_u64_lengths",
        ):
            with self.subTest(name=name):
                body = _rust_function_body(source, name)

                self.assertIn("if check_payload_size {", body)
                self.assertIn("let len = slot.len.load(Ordering::Relaxed) as usize;", body)
                self.assertIn("return TryGetMany::PayloadTooLarge(len);", body)
                self.assertNotIn(
                    "return TryGetMany::PayloadTooLarge(\n"
                    "                                    slot.len.load(Ordering::Relaxed) as usize,\n"
                    "                                );",
                    body,
                )

    def test_fixed_single_message_copy_into_methods_use_single_record_loop(
        self,
    ) -> None:
        expected_helper = {
            "fixed_queue.rs": "get_fixed_into_ptr_loop",
            "fixed_spsc_queue.rs": "get_into_ptr_loop",
        }
        for path, helper in expected_helper.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                for name in (
                    "get_into",
                    "get_many_into_lengths",
                    "get_many_fixed_into_count_unchecked_with_record_size",
                    "get_many_fixed_into_lengths_unchecked",
                ):
                    body = _rust_function_body(source, name)

                    self.assertIn(helper, body, name)

    def test_fixed_single_receive_loops_do_not_branch_on_payload_too_large(
        self,
    ) -> None:
        expected_helpers = {
            "queue.rs": ("get_fixed_into_ptr_unchecked_loop",),
            "spsc_queue.rs": ("get_fixed_into_ptr_unchecked_loop",),
            "fixed_queue.rs": ("get_fixed_into_ptr_loop",),
            "fixed_spsc_queue.rs": ("get_into_ptr_loop",),
        }
        for path, helpers in expected_helpers.items():
            source = (ROOT / "src" / path).read_text()
            for name in helpers:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertNotIn("TryGetInto::PayloadTooLarge", body)
                    self.assertNotIn("unreachable!", body)
                    self.assertIn("TryGetFixedInto::Loaded", body)
                    self.assertIn("TryGetFixedInto::Closed", body)
                    self.assertIn("TryGetFixedInto::Empty", body)

    def test_fixed_ring_single_get_into_ptr_is_not_batch_wrapper(self) -> None:
        expected = {
            "ring.rs": ("try_get_fixed_into_ptr", "try_get_many_full_slots_into_ptr"),
            "fixed_spsc_ring.rs": ("try_get_into_ptr", "try_get_many_into_ptr"),
        }
        for path, (function_name, batch_helper) in expected.items():
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, function_name)

                self.assertNotIn(batch_helper, body)
                self.assertIn("TryGetFixedInto::Loaded", body)

    def test_fixed_batch_receive_loops_do_not_branch_on_payload_too_large(
        self,
    ) -> None:
        expected_helpers = {
            "queue.rs": ("get_many_fixed_into_count_unchecked_loop",),
            "spsc_queue.rs": ("get_many_fixed_into_count_unchecked_loop",),
            "fixed_queue.rs": ("get_many_into_count_loop",),
            "fixed_spsc_queue.rs": ("get_many_into_count_loop",),
        }
        for path, helpers in expected_helpers.items():
            source = (ROOT / "src" / path).read_text()
            for name in helpers:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertNotIn("TryGetMany::PayloadTooLarge", body)
                    self.assertNotIn("unreachable!", body)
                    self.assertIn("TryGetManyFixedInto::Loaded", body)
                    self.assertIn("TryGetManyFixedInto::Closed", body)
                    self.assertIn("TryGetManyFixedInto::Empty", body)

    def test_fixed_batch_ring_get_into_ptr_uses_fixed_result_enum(self) -> None:
        expected_helpers = {
            "ring.rs": (
                "try_get_many_fixed_into_ptr_unchecked_nonempty",
                "try_get_many_full_slots_into_ptr_nonempty",
            ),
            "spsc_ring.rs": (
                "try_get_many_fixed_into_ptr_unchecked_nonempty",
                "try_get_many_full_slots_into_ptr_nonempty",
            ),
            "fixed_spsc_ring.rs": ("try_get_many_into_ptr_nonempty",),
        }
        for path, helpers in expected_helpers.items():
            source = (ROOT / "src" / path).read_text()
            for name in helpers:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)

                    self.assertNotIn("TryGetMany::Loaded", body)
                    self.assertNotIn("TryGetMany::Closed", body)
                    self.assertNotIn("TryGetMany::Empty", body)
                    self.assertIn("TryGetManyFixedInto::Loaded", body)
                    self.assertIn("TryGetManyFixedInto::Closed", body)
                    self.assertIn("TryGetManyFixedInto::Empty", body)

    def test_shared_batch_put_loops_cache_producer_claim_limit(self) -> None:
        methods_by_path = {
            "queue.rs": (
                "put_many_from_loop",
                "put_many_payloads_loop",
                "put_many_repeated_loop",
            ),
            "fixed_queue.rs": (
                "put_many_from_loop",
                "put_many_ptr_array_loop",
                "put_many_repeated_loop",
            ),
        }
        for path, names in methods_by_path.items():
            source = (ROOT / "src" / path).read_text()
            helper = _rust_function_body(source, "producer_request_size")

            self.assertIn("remaining.min(producer_request_limit)", helper)
            self.assertNotIn("if block", helper)
            for name in names:
                with self.subTest(path=path, name=name):
                    body = _rust_function_body(source, name)
                    loop_start = body.index("while remaining > 0")
                    before_loop = body[:loop_start]
                    loop_body = body[loop_start:]

                    self.assertIn(
                        "let producer_claim_limit = self.producer_claim_limit;",
                        before_loop,
                    )
                    compact_before_loop = "".join(before_loop.split())
                    self.assertIn(
                        "letproducer_request_limit=ifblock{producer_claim_limit}else{usize::MAX};",
                        compact_before_loop,
                    )
                    self.assertNotIn("self.producer_claim_limit", loop_body)
                    self.assertNotIn("producer_request_size(remaining, block", loop_body)
                    self.assertIn(
                        "producer_request_size(remaining, producer_request_limit)",
                        loop_body,
                    )

    def test_ring_capacity_masks_use_plain_word_sentinel(self) -> None:
        layout_source = (ROOT / "src" / "layout.rs").read_text()

        self.assertIn("pub capacity_mask: u64,", layout_source)
        self.assertIn(
            "pub(crate) fn power_of_two_capacity_mask(capacity: u64) -> u64",
            layout_source,
        )

        ring_index = _rust_function_body(layout_source, "ring_index")
        self.assertIn("if mask != 0", ring_index)
        self.assertNotIn("match mask", ring_index)
        self.assertNotIn("Option<u64>", layout_source)

        for path in ("ring.rs", "spsc_ring.rs", "fixed_spsc_ring.rs"):
            with self.subTest(path=path):
                source = (ROOT / "src" / path).read_text()
                self.assertNotIn("capacity_mask: Option<u64>", source)
                self.assertIn("capacity_mask: u64", source)

    def test_ring_pointer_helpers_are_inline(self) -> None:
        cases = {
            "layout.rs": (
                "header_ptr",
                "slot_meta_ptr",
                "payload_ptr",
            ),
            "fixed_spsc_ring.rs": (
                "header_ptr",
                "payload_ptr",
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    marker = f"unsafe fn {name}("
                    start = source.index(marker)
                    before = source[max(0, start - 80) : start]

                    self.assertIn("#[inline(always)]", before)

    def test_slot_meta_pointer_helpers_use_typed_slot_pointer_arithmetic(self) -> None:
        cases = {
            "layout.rs": "slot_meta_ptr",
        }
        for path, name in cases.items():
            with self.subTest(path=path, name=name):
                source = (ROOT / "src" / path).read_text()
                body = _rust_function_body(source, name)

                self.assertIn("as *mut SlotMeta", body)
                self.assertIn(".add(index)", body)
                self.assertNotIn("index * size_of::<SlotMeta>()", body)

    def test_ring_hot_accessors_are_forced_inline(self) -> None:
        cases = {
            "ring.rs": (
                "capacity",
                "slot_size",
                "header",
                "claim_pointers",
                "claim_pointers_from_base",
                "base",
            ),
            "spsc_ring.rs": (
                "capacity",
                "slot_size",
                "header",
                "claim_pointers_from_base_header",
                "base",
            ),
            "fixed_spsc_ring.rs": (
                "capacity",
                "record_size",
                "header",
                "claim_pointers",
                "base",
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    marker = f"fn {name}("
                    start = source.index(marker)
                    before = source[max(0, start - 80) : start]

                    self.assertIn("#[inline(always)]", before)

    def test_hot_batch_helpers_are_forced_inline(self) -> None:
        cases = {
            "queue.rs": ("producer_request_size",),
            "fixed_queue.rs": ("producer_request_size",),
            "spsc_queue.rs": (
                "use_full_slot_copy_path",
                "producer_request_size",
            ),
            "fixed_spsc_queue.rs": ("producer_request_size",),
            "spsc_ring.rs": (
                "available_for_put",
                "available_for_get",
                "copy_packed_records_into_slots",
                "copy_packed_records_from_slots_unchecked",
                "fill_repeated_records",
            ),
            "fixed_spsc_ring.rs": (
                "available_for_put",
                "available_for_get",
            ),
            "ring.rs": (
                "copy_packed_records_into_slots",
                "copy_packed_records_from_slots_unchecked",
                "copy_fixed_records_from_ptr_array",
                "copy_repeated_fixed_records_into_slots",
                "fill_repeated_records",
            ),
        }
        for path, names in cases.items():
            source = (ROOT / "src" / path).read_text()
            for name in names:
                with self.subTest(path=path, name=name):
                    marker = f"fn {name}("
                    start = source.index(marker)
                    before = source[max(0, start - 80) : start]

                    self.assertIn("#[inline(always)]", before)
