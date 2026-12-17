扩展指南
========

本页讲三条扩展路径： 自定义任务类型、 ``task`` / ``async_task`` 装饰
器、自定义 logging backend 。前提知识在 :doc:`architecture` 与
:doc:`core-design` 。

自定义任务类型
--------------

``run()`` 的模板方法结构
~~~~~~~~~~~~~~~~~~~~~~~~

:py:class:`~takler.core.Task` 的 ``run()`` 是一个三段模板：

#. ``before_run()`` —— ``Task.run`` 在进入可覆写钩子前调用
   ``increment_try_no`` ： ``try_no`` 加一、分配新的 ``attempt_id`` 、清
   空 ``task_id`` 与 ``aborted_reason`` 、轮换一次性
   ``job_password`` 、刷新 generated 参数；
#. ``do_run()`` —— **子类的扩展点** ，做真正的提交。返回 ``False``
   则中止本次运行， ``after_run`` 不会执行（提交失败走这条路，任务不
   会被置成 ``submitted`` ）；
#. ``after_run()`` —— 把任务置为 ``submitted`` 并触发 swim 状态传播
   。

:py:class:`~takler.tasks.shell.ShellScriptTask` 就是照这个形状实现
的。``do_run`` 里渲染脚本、写作业文件并登记本地提交命令，
之后的状态推进（ ``active`` → ``complete`` / ``aborted`` ）由作业进
程经 child 命令上报驱动（见 :doc:`architecture` 的时序图）。

两种语义模式
~~~~~~~~~~~~

* **派生外部工作** （ ``ShellScriptTask`` 模式）：覆写 ``do_run`` ，在
  里面把作业交出去就返回 ``True`` ； ``after_run`` 置
  ``submitted`` ，之后等外部工作经 child 命令上报。**不要** 在
  ``do_run`` 里自己调 ``complete()`` —— 它返回后 ``after_run`` 会把
  状态盖回 ``submitted`` 。
* **进程内即时完成** ：注册类型覆写 ``after_run()`` ，先调用父类方法
  进入 ``submitted`` ，再自己
  ``init()`` → 干活 → ``complete()`` 。函数体跑在 **服务端进程** 的
  调度主循环里，耗时操作会卡住所有 flow 的调度，只适合秒级以内的任
  务。

后一种的最小例子：

.. code-block:: python

    from pathlib import Path

    from takler.core import Task


    class MarkerTask(Task):
        """运行即在 marker_path 写一行节点路径的内联任务。"""

        def __init__(self, name: str, marker_path=None):
            super().__init__(name)
            self.marker_path = marker_path

        def after_run(self):
            super().after_run()  # -> submitted
            self.init()     # -> active
            Path(self.marker_path).write_text(self.node_path + "\n")
            self.complete() # -> complete

注册的 Task 子类不能覆写 ``run()`` ；共同入口负责分配执行身份。
``@task`` 装饰器通过共同的 ``Task.run`` 入口运行同步函数。服务为
``halted`` 时，入口在分配身份前拒绝执行；自定义 ``do_run`` 启动
外部工作前也应重新检查服务状态，延迟启动的进程须在实际派生前再检查。

服务内的同步调用边界
~~~~~~~~~~~~~~~~~~~~

* 注册后的 Python 对象仍指向同一个 Rust 实时状态。使用原对象的方法发起
  变更，最外层写入完成后才唤醒调度器。服务写入应在所属事件循环中串行执行。
  任何同步回调都可能延长持锁时间。不得依靠某个固定的检查次数或顺序计时。
* 内置执行路径在 ``before_run`` 之后、``do_run`` 之前授权。
  ``before_run`` 可以看见临时身份。自动 Shell 会复核资格，钩子中发生
  暂停或依赖变化时可能撤销准备。需要外部副作用的逻辑应放在授权之后。
* 只有服务自动遍历、且 ``run``、``do_run``、``submit`` 均保持内置实现的
  Shell 路径享受名额预留。渲染和前后钩子仍同步执行。嵌套提交、直接调用、
  覆写提交方法或自行接管 ``resolve_dependencies`` 的代码需处理自身的容量和失败。
* 覆写时钟更新或 ``calendar_changed`` 时，按原周期检查时间。
  同步 ``@task`` 可在一次检查中完成并唤醒其他任务。
  ``async_task`` 仍不支持。注册和恢复要求不变，见 :doc:`/operation/scheduling`。

受信任注册与独立 codec
~~~~~~~~~~~~~~~~~~~~~~

在服务启动代码中显式注册类型。上传定义只能引用已经注册的稳定 ID，
不能指定模块路径、函数源码或自动发现入口。构造器由注册项提供，
可以接收定义参数；构建阶段不得读取文件或执行任务。

.. code-block:: python

    from takler.schema.definition import DefinitionModel
    from takler.serialization import NodeRegistration, get_registry

    class MarkerDefinition(DefinitionModel):
        marker_path: str

    class MarkerRuntime(DefinitionModel):
        pass

    get_registry().register(NodeRegistration(
        type_id="example.marker",
        python_type=MarkerTask,
        kind="task",
        definition_schema=MarkerDefinition,
        export_definition=lambda node: {"marker_path": str(node.marker_path)},
        construct=lambda name, data: MarkerTask(name, data.marker_path),
        runtime_schema=MarkerRuntime,
        export_runtime=lambda node: {},
        restore_runtime=lambda node, data: None,
        query=lambda node: {"marker_path": str(node.marker_path)},
    ))

定义字段位于 ``type_data``，运行扩展字段位于 checkpoint 的
``runtime_data``。schema 必须 strict 且 extra=forbid；禁止重复 ID、
重复精确 Python 类型或覆盖内建 ``takler.*`` 命名空间。缺少某个入口
需要的 codec 会报 ``missing_codec``，未知类型报 ``unknown_type`` /
``unregistered_type``。查询投影接口供后续只读查询接入，必须剔除
``secret_fields``，不能返回执行对象。

注册是受信任 Python 代码，codec 不是沙箱。不要在定义 schema 中声明
运行身份、口令或认证字段；业务机密也不能进入查询投影。
``job_password`` 只由 checkpoint 独立的在途口令映射保存。

生成变量
~~~~~~~~

任务自带的 generated 参数（ ``TAKLER_NAME`` / ``TAKLER_ATTEMPT_ID`` /
``TAKLER_PASS`` 等六个）
由 ``TaskNodeGeneratedParameters`` 提供。自定义类型要加自己的生成变
量时，照 ``ShellScriptTask`` 的三件套抄：一个 pydantic 模型集中声明
字段与 ``update_parameters`` ，再覆写任务上的
``update_generated_parameters`` / ``find_generated_parameter`` /
``generated_parameters_only`` 三个方法做合并与查找。规则细节见
:doc:`/guide/variables` 。

``task`` 与 ``async_task`` 装饰器
---------------------------------

``takler.core.task(name)`` 把一个函数变成内联任务： 调用被装饰函数即
得到一个 ``Task`` 子类实例，其 ``run()`` 按上面「进程内即时完成」模
式执行 —— ``init()`` → 函数体（ ``self`` 注入为关键字参数） →
``complete()`` 。适合本地示例、冒烟测试与秒级任务。生成的局部类型没有稳定身份，
未经显式注册可重建工厂和 codec 不得导出或恢复。

``async_task`` 保留公开装饰器符号，但装饰函数时立即报告不支持，
不会创建任务或调用函数体。完整异步执行模型尚未实现；需要同步内联
函数时使用 ``task`` 。自定义 ``Task`` 的 ``run``、``before_run``、
``do_run``、``after_run`` 也必须是同步函数。异步覆盖会在类型构建、
注册或服务启动前被拒绝，不会作为一次成功提交。

自定义 logging backend
----------------------

日志子系统（配置项见 :doc:`/operation/logging` ）的后端抽象是两层的
ABC ，都在 ``takler/logging/backends/__init__.py`` ：

* ``LoggingBackend`` 三个抽象方法： ``map_level`` （把 canonical 级别
  映射到底层库的表示；不支持的级别向 **更详细** 的方向就近回落，模
  块级 ``map_level`` 助手已实现在这个逻辑）、 ``apply_config`` （安
  装 sink 并设级别；必须幂等 —— 先拆掉自己上次装的 sink 再装新
  的； **不向调用方抛异常** ，应用失败的设置经返回的
  ``ApplyResult`` 上报）、 ``get_named_logger`` ；
* ``NamedLogger`` 只需实现 ``log`` 一个抽象方法，
  ``trace`` ~ ``critical`` 六个便捷方法已在其上搭好。

**选择机制是探测，不是注册表** ： ``select_backend()`` 尝试
``import loguru`` ，成功用 ``LoguruBackend`` ，否则用
``StdlibBackend`` ，结果按进程缓存。目前没有注册自定义后端的公开
API —— 要装自己的实现，只能在首次 ``get_logger`` 之前替换
``takler.logging.backends`` 里的模块级私有单例 ``_BACKEND`` ，这属于
内部接缝，不享受接口稳定性保证； ``reset_backend()`` 是测试专用，生产代码不应调
用。

验证清单
--------

一个自定义任务类型落地前，建议逐项过一遍：

#. 单元测试： ``run()`` 模板顺序（ ``before_run`` → ``do_run`` →
   ``after_run`` ）、 ``do_run`` 返回 ``False`` 不进
   ``submitted`` ；
#. 定义与 runtime 分别往返，确认 type_id 还原原类型与自定义字段，
   并验证未注册/缺 codec 时明确失败；
#. 重启恢复： 把 flow 载入服务、快照、重启，确认恢复成功且在途状态
   正确（步骤参考 :doc:`/tutorial/advanced-topics/restart` ）。
