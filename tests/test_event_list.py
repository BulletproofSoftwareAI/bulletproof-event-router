"""The router needs its event list (taxonomy.yaml): it does not start without one, and it never
accepts an event that the list could not check."""

import asyncio
import os
import shutil
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
EXAMPLE = REPO / "config.example" / "taxonomy.yaml"


@pytest.fixture()
def main(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(REPO))
    monkeypatch.setenv("DLQ_PATH", str(tmp_path / "router.sqlite"))
    monkeypatch.setenv("EVENTS_DIR", str(tmp_path))
    for mod in list(sys.modules):
        if mod == "app" or mod.startswith("app."):
            del sys.modules[mod]
    from app import main

    return main


def start(main):
    async def run():
        async with main.lifespan(main.app):
            pass

    asyncio.run(run())


def test_no_start_without_the_event_list(main):
    with pytest.raises(RuntimeError, match=r"does not start without its event list: .*taxonomy\.yaml does not exist"):
        start(main)


@pytest.mark.parametrize("text", ["", "categories: {}\n", "version: 1\n", "- a\n", "categories: [\n"])
def test_no_start_with_an_event_list_that_lists_nothing(main, tmp_path, text):
    (tmp_path / "taxonomy.yaml").write_text(text)
    with pytest.raises(RuntimeError, match="has no usable 'categories'"):
        start(main)


@pytest.mark.parametrize("make", [
    lambda path: path.mkdir(),
    lambda path: path.write_bytes(b"categories: {s\xff: {}}\n"),
], ids=["a directory", "not UTF-8"])
def test_no_start_with_an_event_list_that_cannot_be_read(main, tmp_path, make):
    make(tmp_path / "taxonomy.yaml")
    with pytest.raises(RuntimeError, match=r"cannot read its configuration: .*taxonomy\.yaml.*EVENTS_DIR"):
        start(main)


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads every file")
@pytest.mark.parametrize("closed", ["taxonomy.yaml", "."])
def test_no_start_without_the_right_to_read_the_event_list(main, tmp_path, monkeypatch, closed):
    events = tmp_path / "events"
    events.mkdir()
    shutil.copy(EXAMPLE, events)
    monkeypatch.setattr(main, "TAXONOMY_PATH", events / "taxonomy.yaml")
    target = events / closed
    mode = target.stat().st_mode
    target.chmod(0)
    try:
        with pytest.raises(RuntimeError, match=r"does not start.*taxonomy\.yaml.*EVENTS_DIR"):
            start(main)
    finally:
        target.chmod(mode)


def test_a_reload_that_cannot_read_the_list_keeps_the_loaded_one(main, tmp_path):
    path = tmp_path / "taxonomy.yaml"
    shutil.copy(EXAMPLE, path)
    main.reload_configs(force=True)
    path.write_bytes(b"\xff")
    os.utime(path, (1, 1))
    with pytest.raises(OSError, match="taxonomy.yaml"):  # the watcher logs it and tries again
        main.reload_configs()
    assert main.validate_event("session", "start")[0]
    assert not main.validate_event("not_listed", "x")[0]


def test_starts_with_the_example_list_alone(main, tmp_path):
    shutil.copy(EXAMPLE, tmp_path)
    start(main)
    assert main.validate_event("session", "start")[0]
    assert not main.validate_event("not_listed", "x")[0]


def test_nothing_is_accepted_while_no_list_is_loaded(main):
    assert main.validate_event("session", "start") == (False, "unknown category: session")


def test_a_reload_without_categories_keeps_the_loaded_list(main, tmp_path):
    path = tmp_path / "taxonomy.yaml"
    shutil.copy(EXAMPLE, path)
    main.reload_configs(force=True)
    path.write_text("version: 2\n")
    os.utime(path, (1, 1))
    main.reload_configs()
    assert main.validate_event("session", "start")[0]
    assert not main.validate_event("not_listed", "x")[0]
