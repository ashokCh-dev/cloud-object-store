"""Workers obey only the newest leader (worker/app/fence.py)."""
import asyncio
import importlib.util
import sys
import types
from pathlib import Path

import pytest


@pytest.fixture
def load(tmp_path, monkeypatch):
    """Load the worker's module under another name: the controller's package is also called 'app'."""
    def start():
        pkg = types.ModuleType("worker_app")
        pkg.__path__ = [str(Path(__file__).parent.parent / "worker" / "app")]
        monkeypatch.setitem(sys.modules, "worker_app", pkg)
        monkeypatch.setenv("DATA_DIR", str(tmp_path))
        for name in ("config", "fence"):
            spec = importlib.util.spec_from_file_location(f"worker_app.{name}", f"{pkg.__path__[0]}/{name}.py")
            module = importlib.util.module_from_spec(spec)
            monkeypatch.setitem(sys.modules, spec.name, module)
            setattr(pkg, name, module)
            spec.loader.exec_module(module)
        pkg.fence.init()
        return pkg.fence
    return start


def test_older_leaders_are_refused_even_after_a_restart(load):
    async def run(fence):
        await fence.admit(3)
        await fence.admit(3)
        for old in (0, 2):
            with pytest.raises(fence.Outdated):
                await fence.admit(old)
    asyncio.run(run(load()))
    fence = load()
    assert fence.term == 3
    with pytest.raises(fence.Outdated):
        asyncio.run(fence.admit(2))


def test_a_change_whose_body_arrives_after_the_new_leader_is_refused(load):
    async def run(fence):
        await fence.admit(1)
        await fence.admit(2)
        with pytest.raises(fence.Outdated):
            async with fence.change(1):
                pytest.fail("ran")
    asyncio.run(run(load()))


def test_the_new_leader_waits_for_changes_that_already_started(load):
    async def run(fence):
        order, go = [], asyncio.Event()

        async def old():
            await fence.admit(1)
            async with fence.change(1):
                order.append("old starts")
                await go.wait()
                order.append("old ends")

        async def new():
            await fence.admit(2)
            order.append("new")
        a = asyncio.create_task(old())
        await asyncio.sleep(0.01)
        b = asyncio.create_task(new())
        await asyncio.sleep(0.1)
        assert order == ["old starts"]
        go.set()
        await asyncio.gather(a, b)
        assert order == ["old starts", "old ends", "new"]
    asyncio.run(run(load()))


def test_a_single_controller_sends_no_term(load):
    async def run(fence):
        await fence.admit(0)
        async with fence.change(0):
            pass
    asyncio.run(run(load()))
