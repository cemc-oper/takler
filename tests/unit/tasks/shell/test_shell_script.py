from pathlib import Path
import shlex
import sys

import pytest

from takler.core import Bunch, Flow
from takler.tasks import ShellScriptTask
from takler.tasks.shell.shell_render import ShellRender


pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="tests for linux only")


@pytest.fixture
def scripts_directory():
    return Path(Path(__file__).parent, "scripts")


@pytest.fixture
def takler_home_directory():
    return Path(Path(__file__).parent, "takler_home")


@pytest.fixture
def takler_include_directory():
    return Path(Path(__file__).parent, "include")


def test_simple_script_render(scripts_directory, takler_home_directory):
    task1_script_path = str(Path(scripts_directory, "task1.takler"))
    task1 = ShellScriptTask("task1", task1_script_path)
    task1.add_parameter("TAKLER_HOME", str(takler_home_directory))
    task1.add_parameter("SLEEP", 30)
    task1.update_generated_parameters()

    shell_script = ShellRender(node=task1)
    shell_script.render_script(script_path=task1_script_path)


def test_script_with_include_render(
    scripts_directory, takler_home_directory, takler_include_directory
):
    with Bunch("nwpc_op") as bunch:
        with Flow("flow1") as flow1:
            bunch.add_flow(flow1)
            task1_script_path = str(
                Path(scripts_directory, "task1_with_include.takler")
            )
            with flow1.add_task(ShellScriptTask("task1", task1_script_path)) as task1:
                task1.add_parameter("TAKLER_HOME", str(takler_home_directory))
                task1.add_parameter("TAKLER_INCLUDE", str(takler_include_directory))
                task1.add_parameter("SLEEP", 30)
                task1.update_generated_parameters()

    shell_script = ShellRender(node=task1)
    shell_script.render_script(script_path=task1_script_path)


def test_command_shquote_keeps_special_path_as_one_argument():
    task = ShellScriptTask("task")
    path = "/tmp/job $' with spaces.sh"
    task.add_parameter("SCRIPT_PATH", path)

    command = ShellRender(task).render_command(
        "orvix submit {{ SCRIPT_PATH | shquote }}"
    )

    assert shlex.split(command) == ["orvix", "submit", path]


def test_reuse_only_the_template_and_check_source_on_every_render(tmp_path):
    import os

    from takler.tasks.shell.shell_render import _simple_template

    source = tmp_path / "template.sh"
    source.write_text("# {{ TOKEN }}\n")
    timestamp = source.stat().st_mtime_ns

    def render(name, token):
        task = ShellScriptTask(name, source)
        task.add_parameter("TAKLER_HOME", str(tmp_path))
        task.add_parameter("TOKEN", token)
        task.update_generated_parameters()
        renderer = ShellRender(task)
        output = renderer.render_script(source).read_text()
        assert renderer.render_command("send {{ TOKEN }}") == f"send {token}"
        return output

    _simple_template.cache_clear()
    assert render("one", "first") == "# first"
    assert render("two", "second") == "# second"
    assert _simple_template.cache_info().hits == 2
    source.write_text("! {{ TOKEN }}\n")
    os.utime(source, ns=(timestamp, timestamp))
    assert render("three", "third") == "! third"
    source.write_text("{% include 'subfile' %} {{ TOKEN }}")
    inc = tmp_path / "subfile"
    inc.write_text("a")
    assert render("four", "fourth") == "a fourth"
    inc.write_text("b")
    assert render("five", "fifth") == "b fifth"
    source.unlink()
    with pytest.raises(ValueError, match="not a regular file"):
        render("six", "last")


def test_large_and_stateful_templates_are_not_shared():
    from takler.tasks.shell.shell_render import MAX_CACHED_SOURCE, _simple_template

    _simple_template.cache_clear()
    task = ShellScriptTask("task")
    task.add_parameter("TOKEN", "value")
    render = ShellRender(task)
    source = " " * MAX_CACHED_SOURCE + "{{ TOKEN }}"
    assert render.render_command(source).strip() == "value"
    assert not _simple_template.cache_info().currsize
    assert _simple_template("{% set x = 1 %}{{ x }}") is None
    assert _simple_template("{{ TOKEN | shquote }}") is None
    assert _simple_template("{{ TOKEN.upper() }}") is None
    for i in range(100):
        assert render.render_command(str(i) + "{{ TOKEN }}") == f"{i}value"
    assert _simple_template.cache_info().currsize == 64
