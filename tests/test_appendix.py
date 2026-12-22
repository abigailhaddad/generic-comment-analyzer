"""Tests for what appendix.py reports about text it did not read. No API key needed."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import appendix  # noqa: E402

QUESTION = {'id': 'q', 'title': 'Q', 'kind': 'summary', 'instruction': 'x', 'map_model': 'm', 'reduce_model': 'm',
            'max_chars': 50, 'max_chunks': 2, 'chunk_policy': 'auto', 'hints': []}


def stats(text, **changes):
    unit = appendix.Unit(uid='u', text=text, weight=1, ids=['C-1'])
    return appendix.plan_question({**QUESTION, **changes}, [unit], 'Rule', appendix.Cache(None))['stats']


def test_a_text_cut_off_by_max_chunks_is_counted():
    long_text = '\n\n'.join(f'paragraph {i} ' + 'x' * 35 for i in range(5))
    assert stats(long_text)['units_over_max_chunks'] == 1
    assert stats(long_text, max_chunks=0)['units_over_max_chunks'] == 0


def test_passages_skipped_for_having_no_keyword_are_not_counted_as_cut_off():
    text = '\n\n'.join(['cost ' + 'x' * 40] + ['y' * 45] * 4)
    s = stats(text, prefilter={'keywords': ['cost']})
    assert (s['units_with_chunks_left_out'], s['units_over_max_chunks']) == (1, 0)


def test_workers_can_be_set_per_question(tmp_path):
    f = tmp_path / 'q.yaml'
    f.write_text('questions:\n  - {id: a, title: A, kind: list, instruction: x, workers: 2}\n')
    assert appendix.load_questions(f)[0]['workers'] == 2


def test_a_quote_that_is_not_in_the_text_is_rejected():
    text = appendix.norm_text('The rule would cost \u201cmore\u201d than it saves.')
    assert appendix.quote_in_text('would cost "more" than', text)
    assert not appendix.quote_in_text('would cost less than', text)
