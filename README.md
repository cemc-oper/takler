# takler

![Maturity-Sandbox](https://img.shields.io/badge/Maturity-Sandbox-F9D71C)
![GitHub Release](https://img.shields.io/github/v/release/cemc-oper/takler)
![PyPI - Version](https://img.shields.io/pypi/v/takler)
[![Documentation Status](https://readthedocs.org/projects/takler/badge/?version=latest)](https://takler.readthedocs.io/zh_CN/latest/?badge=latest)
![ci](https://github.com/cemc-oper/takler/actions/workflows/ci.yml/badge.svg)
[![Codacy Badge](https://app.codacy.com/project/badge/Grade/9900bc93e2a540d0926aca37a62c4a62)](https://app.codacy.com/gh/cemc-oper/takler/dashboard?utm_source=gh&utm_medium=referral&utm_content=&utm_campaign=Badge_grade)

> :construction: takler is under construction.

Takler is a workflow scheduler for numerical weather prediction (NWP). Define
workflows in Python, run jobs as their dependencies are met, and monitor their
status from the command line or a terminal interface.

## Quick Start

Install Takler with Python 3.11 or newer and start the scheduler.

```bash
pip install takler
takler-server
```

In another terminal, verify the connection with the bundled Python client.

```bash
takler-client-py ping
```

Stop the server with `Ctrl+C`, then define and run your first workflow in the
[getting-started tutorial](https://takler.readthedocs.io/zh-cn/latest/tutorial/getting-started/index.html).

Install `takler[tui]` for the terminal interface. The Go client is available
separately from [takler-client](https://github.com/cemc-oper/takler-client).

## Documentation (中文文档)

- [User guide](https://takler.readthedocs.io/zh-cn/latest/guide/index.html) for workflow definitions, client commands, and queries.
- [Operations guide](https://takler.readthedocs.io/zh-cn/latest/operation/index.html) for deployment, service control, and checkpoint recovery.
- [Contributing guide](https://takler.readthedocs.io/zh-cn/latest/develop/contributing.html) for development, testing, and releases.

## LICENSE

Copyright &copy; 2022-2026, developers at cemc-oper.

*takler* is licensed under [Apache License, Version 2.0](./LICENSE)

<span style="color:#01665e">t</span><span style="color:#5ab4ac">a</span><span style="color:#c7eae5">k</span><span style="color:#f6e8c3">l</span><span style="color:#d8b365">e</span><span style="color:#8c510a">r</span>
