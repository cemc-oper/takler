检查作业生成
=============

在前一节，我们已经实现第一个任务 ( task1.takler 文件 )。
task1.takler 脚本需要经过预处理生成作业文件 (job file)。
这个过程由 takler 服务在任务运行前自动完成。

以下教程会在本地**写入预览作业文件**。要在提交前只读检查定义、模板和
命令，使用 :doc:`/guide/results` 的 ``preflight``。它会明确区分检查失败
和仍未验证的部分。

检查作业
-----------

在工作流运行前可以检查作业生成过程，检查包括：

* 定位 takler 脚本文件，对应工作流定义中的每个任务 (``ShellScriptTask``)。
  本例中使用 ``TAKLER_SCRIPT`` 直接指定脚本路径。
* 进行预处理

当工作流较复杂且包含许多 takler 脚本时，这种检查可以节省大量时间。

检查作业生成时需要注意以下几点：

1. 作业检查 **独立** 于 takler 服务，因此作业文件中的 ``TAKLER_HOST`` 和 ``TAKLER_PORT`` 被替换为默认值 (``localhost`` 和 ``33083``)。
2. 执行前的预览文件名为 ``t1.job0``；真正执行时文件名包含本轮
   ``attempt_id``，例如 ``t1.job<UUID>``，不同尝试不会覆盖。
3. 默认情况下，作业文件在 ``TAKLER_HOME`` 目录下生成。

使用 ``takler.tasks.shell.check_job_creation`` 函数完成检查。

更新 **test.py**

.. literalinclude:: /../examples/getting_started/step2_check_job_creation.py
    :language: python
    :linenos:

运行脚本

.. code-block:: bash

    python test.py

显示如下结果（注：删掉部分日志信息）

.. code-block::

    |- test [unknown]
      |- t1 [unknown]
    Job generation success: ${TAKLER_HOME}/test/t1.job0
    Render run command success: ${TAKLER_HOME}/test/t1.job0 1> ${TAKLER_HOME}/test/t1.0 2>&1
    check job creation results: 1 total, 1 success, 0 failed.


练习
-----

1. 在 ``$TAKLER_HOME/test.py`` 文件中增加作业创建检查。
2. 运行修改后的 **test.py**
3. 检查生成的预览作业文件 ``$TAKLER_HOME/test/t1.job0``
