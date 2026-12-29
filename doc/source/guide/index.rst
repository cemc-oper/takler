用户指南
==================================

本章是主题式参考手册，按主题查阅 takler 的概念、配置项与用法，
不要求按顺序阅读。如果你是第一次接触 takler，建议先完成 :doc:`/tutorial/index`。

先用 :doc:`results` 检查定义与模板。已有工作流可在 :doc:`tui` 中查看，
也可通过 :doc:`monitoring` 持续读取指定范围。

下图展示一次 job 的典型生命周期。

.. mermaid::

    flowchart LR
        queued --> submitted --> active --> complete
        active --> aborted

客户端命令通常同时提供 Go 客户端 ``takler_client`` 与 Python 客户端
``takler-client-py`` 两种写法：

.. tab-set::

    .. tab-item:: takler_client

        .. code-block:: bash

            takler_client ping

    .. tab-item:: takler-client-py

        .. code-block:: bash

            takler-client-py ping

.. toctree::
   :hidden:
   :maxdepth: 2

   concepts
   embedded
   node-status
   defining-flows
   trigger-expression
   variables
   attributes/index
   task-script
   job-management
   cli
   query
   monitoring
   results
   tui
   ecflow-differences
