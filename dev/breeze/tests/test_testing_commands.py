# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from __future__ import annotations

import contextlib
import subprocess
from multiprocessing.pool import Pool
from unittest import mock
from unittest.mock import patch

import pytest
from click import UsageError
from click.testing import CliRunner

from airflow_breeze.commands.testing_commands import (
    TimeoutHandler,
    _run_tests_in_pool,
    airflowctl_integration_tests,
)
from airflow_breeze.params.shell_params import ShellParams
from airflow_breeze.utils.console import Output


@pytest.fixture
def runner(monkeypatch):
    monkeypatch.setenv("SKIP_SAVING_CHOICES", "true")
    return CliRunner()


@pytest.mark.parametrize(
    ("args", "docker_image", "expected_image", "expected_skip_image_check"),
    [
        pytest.param(
            ["--airflow-version", "3.3.2", "--python", "3.12"],
            None,
            "apache/airflow:3.3.2-python3.12",
            True,
            id="released-image",
        ),
        pytest.param(
            ["--airflow-version", "3.3.2", "--python", "3.12"],
            "ghcr.io/apache/airflow/main/prod/python3.11:latest",
            "apache/airflow:3.3.2-python3.12",
            True,
            id="airflow-version-wins-over-docker-image-env",
        ),
        pytest.param(
            ["--image-name", "my/image:tag"],
            None,
            "my/image:tag",
            False,
            id="explicit-image-keeps-check",
        ),
    ],
)
@patch("airflow_breeze.commands.testing_commands.perform_environment_checks", autospec=True)
@patch(
    "airflow_breeze.commands.testing_commands.run_docker_compose_tests", autospec=True, return_value=(0, "")
)
def test_airflow_ctl_integration_tests_image_choice(
    mock_run_docker_compose_tests,
    mock_perform_environment_checks,
    runner,
    args,
    docker_image,
    expected_image,
    expected_skip_image_check,
):
    result = runner.invoke(airflowctl_integration_tests, args, env={"DOCKER_IMAGE": docker_image})

    assert result.exit_code == 0, result.output
    kwargs = mock_run_docker_compose_tests.call_args.kwargs
    assert kwargs["image_name"] == expected_image
    assert kwargs["skip_image_check"] is expected_skip_image_check


@patch("airflow_breeze.commands.testing_commands.perform_environment_checks", autospec=True)
@patch(
    "airflow_breeze.commands.testing_commands.run_docker_compose_tests", autospec=True, return_value=(0, "")
)
def test_airflow_ctl_integration_tests_rejects_airflow_version_with_image_name(
    mock_run_docker_compose_tests, mock_perform_environment_checks, runner
):
    with pytest.raises(UsageError, match="--airflow-version and --image-name cannot be used together"):
        runner.invoke(
            airflowctl_integration_tests,
            ["--airflow-version", "3.3.2", "--image-name", "my/image:tag"],
            standalone_mode=False,
            catch_exceptions=False,
        )


RUN_PROJECTS = {"breeze-airflow-test-core", "breeze-airflow-test-api"}
# One line per running container, as `docker ps --format '{{.ID}} {{.Label "com.docker.compose.project"}}'`
# prints them. Kind nodes carry no compose project label, so their label column is empty.
DOCKER_PS_OUTPUT = "\n".join(
    [
        "aaa breeze-airflow-test-core",
        "bbb breeze-airflow-test-api",
        "ccc airflow-ingestion-stats",
        "ddd ",
        "eee breeze-airflow-test-core-other-run",
    ]
)


def _docker_ps_result(stdout: str) -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(args=["docker", "ps"], returncode=0, stdout=stdout, stderr="")


def _killed_containers(mock_run_command: mock.MagicMock) -> list[tuple[str, list[str]]]:
    killed = []
    for call in mock_run_command.call_args_list:
        cmd = call.args[0]
        if cmd[:2] == ["docker", "kill"]:
            killed.append((cmd[3], cmd[4:]))
    return killed


@pytest.fixture
def handler() -> TimeoutHandler:
    timeout_handler = TimeoutHandler(shell_params=ShellParams(), terminated_on_timeout_output_list=[False])
    timeout_handler.set_compose_project_names(RUN_PROJECTS)
    return timeout_handler


@mock.patch.dict("os.environ", {"CI": "false"})
@mock.patch("airflow_breeze.commands.testing_commands.sleep", autospec=True)
@mock.patch("airflow_breeze.commands.testing_commands.run_command", autospec=True)
def test_timeout_signals_only_containers_of_the_test_run(mock_run_command, mock_sleep, handler):
    mock_run_command.side_effect = lambda cmd, **kwargs: _docker_ps_result(
        DOCKER_PS_OUTPUT if cmd[:3] == ["docker", "ps", "--format"] else ""
    )

    handler.timeout_method(signum=None, frame=None)

    assert _killed_containers(mock_run_command) == [
        ("SIGTERM", ["aaa", "bbb"]),
        ("SIGKILL", ["aaa", "bbb"]),
    ]
    assert handler.terminated_on_timeout_output_list == [True]


@mock.patch.dict("os.environ", {"CI": "false"})
@mock.patch("airflow_breeze.commands.testing_commands.sleep", autospec=True)
@mock.patch("airflow_breeze.commands.testing_commands.run_command", autospec=True)
def test_timeout_kills_only_containers_left_after_term(mock_run_command, mock_sleep, handler):
    docker_ps_outputs = iter(
        [DOCKER_PS_OUTPUT, "bbb breeze-airflow-test-api\nccc airflow-ingestion-stats", ""]
    )
    mock_run_command.side_effect = lambda cmd, **kwargs: _docker_ps_result(
        next(docker_ps_outputs) if cmd[:3] == ["docker", "ps", "--format"] else ""
    )

    handler.timeout_method(signum=None, frame=None)

    assert _killed_containers(mock_run_command) == [("SIGTERM", ["aaa", "bbb"]), ("SIGKILL", ["bbb"])]


@pytest.mark.parametrize("compose_project_names", [set(), {"breeze-airflow-test-www"}])
@mock.patch.dict("os.environ", {"CI": "false"})
@mock.patch("airflow_breeze.commands.testing_commands.sleep", autospec=True)
@mock.patch("airflow_breeze.commands.testing_commands.run_command", autospec=True)
def test_timeout_sends_no_signal_without_containers_of_the_test_run(
    mock_run_command, mock_sleep, handler, compose_project_names
):
    handler.set_compose_project_names(compose_project_names)
    mock_run_command.side_effect = lambda cmd, **kwargs: _docker_ps_result(
        DOCKER_PS_OUTPUT if cmd[:3] == ["docker", "ps", "--format"] else ""
    )

    handler.timeout_method(signum=None, frame=None)

    assert _killed_containers(mock_run_command) == []
    assert handler.terminated_on_timeout_output_list == [True]


@mock.patch("airflow_breeze.commands.testing_commands.check_async_run_results", autospec=True)
@mock.patch("airflow_breeze.commands.testing_commands.run_with_pool", autospec=True)
def test_run_tests_in_pool_registers_compose_projects_with_timeout_handler(
    mock_run_with_pool, mock_check_async_run_results, handler
):
    @contextlib.contextmanager
    def fake_run_with_pool(all_params, **kwargs):
        yield mock.MagicMock(spec=Pool), [mock.MagicMock(spec=Output) for _ in all_params]

    mock_run_with_pool.side_effect = fake_run_with_pool

    _run_tests_in_pool(
        debug_resources=False,
        extra_pytest_args=(),
        include_success_outputs=False,
        parallelism=2,
        shell_params=ShellParams(project_name="breeze-wt-abc123"),
        skip_cleanup=False,
        skip_docker_compose_down=False,
        test_timeout=60,
        tests_to_run=["Core", "Providers[amazon]"],
        handler=handler,
    )

    assert handler.compose_project_names == {
        "breeze-wt-abc123-airflow-test-core",
        "breeze-wt-abc123-airflow-test-providers_amazon",
    }
