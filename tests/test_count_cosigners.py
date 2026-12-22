"""Tests for the counting half of count_cosigners.py. The model's reply is stubbed, so no API key is needed."""
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import count_cosigners as cc  # noqa: E402


def person(name, affiliation=""):
    return cc.Signer(name=name, kind="person", affiliation=affiliation, representative="")


def org(name, representative=""):
    return cc.Signer(name=name, kind="organization", affiliation="", representative=representative)


@pytest.fixture
def count(monkeypatch):
    def run(signers, total=0, quote=""):
        reply = cc.Extraction(signers=signers, stated_total=total, stated_total_quote=quote, list_continues=False)
        monkeypatch.setattr(cc, "_extract", lambda *args: [reply])
        listed = "\n".join(f"{s.name}\n{s.affiliation}\n{s.representative}" for s in signers)
        return cc.count_cosigners(f"{quote}\n{listed}")
    return run


THREE = [person("Ann Lee"), person("Bo Kim"), person("Cy Roe")]


def test_single_author_is_zero(count):
    assert count([person("Ann Lee")]) == 0


@pytest.mark.parametrize("quote,total", [
    ("the undersigned 42 organizations", 42),
    ("the undersigned forty-two organizations", 42),
    ("one hundred and eighteen scholars", 118),
    ("signed by 1,200 individuals", 1200),
])
def test_stated_total_is_used_when_the_list_is_elsewhere(count, quote, total):
    assert count([person("Ann Lee")], total, quote) == total


@pytest.mark.parametrize("quote,total", [
    ("in 2012 many groups signed", 12),
    ("signed by 1,200 individuals", 200),
    ("signed by many individuals", 40),
])
def test_stated_total_must_be_a_whole_number_in_the_quote(count, quote, total):
    assert count(THREE, total, quote) == 3


def test_others_are_added_to_the_names_beside_them(count):
    assert count(THREE, 1200, "Ann Lee, Bo Kim, Cy Roe and 1,200 others") == 1203


def test_others_who_are_also_listed_are_not_counted_twice(count):
    assert count(THREE, 2, "Ann Lee and two other scholars") == 3


def test_more_names_than_the_letter_states_are_all_counted(count):
    assert count(THREE, 2, "the undersigned 2 scholars") == 3


def test_staff_signing_under_one_letterhead_replace_the_organization(count):
    signers = [org("Gear Fund", "Ann Lee"), person("Bo Kim", "Director, Gear Fund")]
    assert count(signers) == 2


def test_acronym_and_full_name_are_one_signer(count):
    assert count([org("Equal Rights Advocates"), org("ERA"), org("Gear Fund")]) == 2


def place(name, state=""):
    return cc.Signer(name=name, kind="organization", affiliation=state, representative="")


@pytest.mark.parametrize("signers,expected", [
    # A list printed twice, once with each state beside the name and once inside it.
    ([place("City of Chicago", "Illinois"), place("City of Seattle", "Washington"),
      place("The City of Chicago, Illinois"), place("The City of Seattle, WA")], 2),
    ([place("City of Chicago"), place("City of Seattle"), place("City of Chicago, Illinois")], 2),
    # Different places, or a national group and its state chapter, stay separate.
    ([place("City of Portland, Oregon"), place("City of Portland, Maine")], 2),
    ([place("City of Portland"), place("City of Portland, Oregon"), place("City of Portland, Maine")], 3),
    ([place("Widget Alliance"), place("Widget Alliance, Ohio")], 2),
])
def test_a_place_with_and_without_its_state_is_one_signer(count, signers, expected):
    assert count(signers) == expected


def test_a_job_title_is_not_a_signer_when_the_officials_are_named(count):
    states = ("Ohio", "Iowa", "Utah")
    titles = [person("Attorney General", state) for state in states]
    named = [person(s.name, f"Attorney General of {state}") for s, state in zip(THREE, states)]
    assert count(titles + named) == 3
