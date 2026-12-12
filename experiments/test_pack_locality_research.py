"""Small, deterministic checks for the offline request-count model."""

from array import array
import unittest

import pack_locality_research as research


class LocalityModelTests(unittest.TestCase):
    def test_reverse_physical_order_is_saved_by_bounded_lookahead(self):
        sizes = array("I", [4, 4, 4])
        offsets = array("Q", [0, 8, 4])
        packs = array("I", [0, 0, 0])
        file = array("I", [0, 1, 2])
        self.assertEqual(research.count_gets([file], sizes, offsets, packs, 16), 3)
        self.assertEqual(
            research.lookahead_file(file, sizes, offsets, packs, 16, 3, 12, 0),
            (1, 12, 12),
        )
        self.assertEqual(
            research.lookahead_file(file, sizes, offsets, packs, 16, 1, 12, 0),
            (3, 12, 12),
        )

    def test_gap_coalescing_exposes_extra_bytes(self):
        sizes, offsets, packs = (
            array("I", [4, 4]),
            array("Q", [0, 10]),
            array("I", [0, 0]),
        )
        file = array("I", [0, 1])
        self.assertEqual(
            research.lookahead_file(file, sizes, offsets, packs, 32, 2, 8, 5), (2, 8, 8)
        )
        self.assertEqual(
            research.lookahead_file(file, sizes, offsets, packs, 32, 2, 8, 6),
            (1, 14, 8),
        )

    def test_prefetch_can_span_file_boundaries(self):
        sizes, offsets, packs = (
            array("I", [4, 4]),
            array("Q", [0, 4]),
            array("I", [0, 0]),
        )
        files = [array("I", [0]), array("I", [1])]
        self.assertEqual(research.count_gets(files, sizes, offsets, packs, 16), 2)
        self.assertEqual(
            research.lookahead_archive(files, sizes, offsets, packs, 16, 2, 8, 0),
            (1, 8, 8),
        )

    def test_repack_keeps_each_chunk_once_and_respects_pack_limit(self):
        archives = [
            (True, 1, 1, [array("I", [0, 1, 2])]),
            (False, 1, 1, [array("I", [0, 1, 2])]),
        ]
        sizes, offsets, packs = (
            array("I", [3, 3, 3]),
            array("Q", [10, 20, 30]),
            array("I", [0, 0, 1]),
        )
        scores = research.score_edges(archives)
        new_packs, new_offsets, moved, made, _ = research.propose(
            scores, sizes, offsets, packs, 2, 6, 1
        )
        self.assertEqual((len(moved), made), (2, 1))
        self.assertEqual(
            research.count_gets(archives[1][3], sizes, new_offsets, new_packs, 100), 2
        )
        self.assertEqual(len({(new_packs[i], new_offsets[i]) for i in range(3)}), 3)

    def test_coaccess_and_lookahead_handle_reverse_order(self):
        archives = [
            (True, 1, 1, [array("I", [0, 2, 1])]),
            (True, 1, 1, [array("I", [1, 2, 0])]),
        ]
        sizes, offsets, packs = (
            array("I", [3, 3, 3]),
            array("Q", [10, 20, 30]),
            array("I", [0, 0, 1]),
        )
        scores = research.score_coaccess(archives, 1)
        new_packs, new_offsets, moved, made, _ = research.propose_coaccess(
            scores, sizes, offsets, packs, 2, 20, 2
        )
        self.assertEqual((len(moved), made), (3, 1))
        for _, _, _, files in archives:
            self.assertEqual(
                research.lookahead_archive(
                    files, sizes, new_offsets, new_packs, 20, 3, 9, 0
                ),
                (1, 9, 9),
            )

    def test_popularity_prioritizes_competing_edges(self):
        archives = [
            (True, 1, 0, [array("I", [0, 1])]),
            (True, 1, 100, [array("I", [0, 2])]),
        ]
        sizes, offsets, packs = (
            array("I", [3, 3, 3]),
            array("Q", [0, 0, 0]),
            array("I", [0, 1, 2]),
        )
        scores = research.score_edges(archives, weighted=True)
        new_packs, new_offsets, moved, _, _ = research.propose(
            scores, sizes, offsets, packs, 3, 6, 2
        )
        self.assertEqual(moved, {0, 2})
        self.assertEqual(
            research.count_gets(archives[1][3], sizes, new_offsets, new_packs, 20), 1
        )


if __name__ == "__main__":
    unittest.main()
