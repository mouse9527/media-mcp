"""M-1047: media_staging_cleanup on a local disk. Nothing there proves which file was deleted (review R8), so it only looks."""

import os

import pytest
from test_pipeline import MOUSE, env  # noqa: F401 (env: fixture)
from test_staging_cleanup import LEFT, cleaner, events, library, part_organized, paths, there

from media_mcp import storage
from media_mcp.errors import ConflictError, PathError


async def test_it_lists_and_deletes_nothing(env):  # noqa: F811
    jid, staging = await part_organized(env)
    before, kept, c = env.jobs.get(jid), library(env), cleaner(env)
    look = await c.cleanup(jid, caller=MOUSE)
    assert paths(look["files"]) == LEFT and look["bytes"] == 40
    with pytest.raises(ConflictError, match="not on an NFS mount"):
        await c.cleanup(jid, caller=MOUSE, dry_run=False)
    await c.wait_idle()
    assert there(staging) == LEFT and library(env) == kept and env.jobs.get(jid) == before
    assert events(env)[-1]["outcome"] == "refused"
    with pytest.raises(PathError, match="not on an NFS mount"):  # nor when asked directly
        env.storage.isolate("VideoStation", f"downloading/{jid}", staging.stat().st_ino)
    assert there(staging) == LEFT


@pytest.mark.parametrize("replaced", [False, True])
def test_a_link_count_is_no_proof(tmp_path, replaced):
    """The count goes down when media-mcp takes the name away, and just the same when somebody puts another file over it."""
    (tmp_path / "a").write_bytes(b"x")
    ino = (tmp_path / "a").stat().st_ino
    if replaced:
        (tmp_path / "b").write_bytes(b"y")
        os.replace(tmp_path / "b", tmp_path / "a")
    folder = os.open(tmp_path, os.O_RDONLY)
    try:
        assert storage._unlink_that("a", folder, ino) is False
    finally:
        os.close(folder)
