"""Tests for form-letter campaign detection: sizes, stable IDs, and the pass that adds personalized letters."""
import os
import sys
from collections import Counter

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from pipeline import detect_campaigns, sweep_orphans_into_campaigns  # noqa: E402


def words(tag, n):
    return ' '.join(f'{tag}{i}' for i in range(n))


LETTER = words('letter', 60)
OTHER = words('other', 60)


def comments(*texts):
    return [{'id': f'C-{i}', 'text': t, 'comment_text': t, 'attachment_text': ''} for i, t in enumerate(texts)]


def assert_sizes_are_true(cs):
    held = Counter(c['campaign_id'] for c in cs if c['campaign_id'] is not None)
    assert held
    for c in cs:
        if c['campaign_id'] is not None:
            assert c['campaign_size'] == held[c['campaign_id']]


def test_size_counts_only_the_comments_a_campaign_keeps():
    """A comment that matches two letters used to be counted in both sizes."""
    both = f"{words('letter', 60)} {words('other', 60)}"
    cs = detect_campaigns(comments(*[LETTER] * 8, *[both] * 6, *[OTHER] * 7))
    assert_sizes_are_true(cs)


def test_campaign_ids_do_not_depend_on_size_order():
    def ids(n_letter, n_other):
        cs = detect_campaigns(comments(*[LETTER] * n_letter, *[OTHER] * n_other))
        return {c['text']: c['campaign_id'] for c in cs}
    assert ids(9, 5) == ids(5, 9)


def test_personalized_letter_joins_its_campaign():
    personal = f"{words('mine', 200)} {LETTER} {words('more', 200)}"
    cs = detect_campaigns(comments(*[LETTER] * 6, personal))
    assert cs[-1]['campaign_id'] is None
    cs = sweep_orphans_into_campaigns(cs)
    assert cs[-1]['campaign_id'] == cs[0]['campaign_id']
    assert_sizes_are_true(cs)
    assert cs[-1]['campaign_size'] == 7


def test_unrelated_letter_sharing_a_short_phrase_stays_out():
    unrelated = f"{words('letter', 12)} {words('mine', 200)}"
    cs = sweep_orphans_into_campaigns(detect_campaigns(comments(*[LETTER] * 6, unrelated)))
    assert cs[-1]['campaign_id'] is None


def test_short_slogan_campaign_does_not_collect_letters():
    slogan = 'no one is above the law ' * 5
    long_letter = f"{words('mine', 300)} no one is above the law no one is above the law"
    cs = sweep_orphans_into_campaigns(detect_campaigns(comments(*[slogan] * 6, long_letter)))
    assert cs[0]['campaign_id'] is not None
    assert cs[-1]['campaign_id'] is None
