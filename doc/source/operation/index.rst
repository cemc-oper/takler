运维
==================================

本章面向部署与运维 takler 服务的读者。先按 :doc:`packages` 选择纯客户端、
原生客户端或服务环境，核实安装来源和实际接收路径。

**部署与配置** ：:doc:`deployment` 覆盖 ``takler-server`` 的安装、
启动前检查、常驻运行与优雅停机； :doc:`connect-config` 是
``connect.yaml`` 的全量字段参考与取值优先级链。

服务何时检查依赖、自动提交名额如何分配以及升级和回退步骤见
:doc:`scheduling`。客户端兼容性、关闭监控和在途作业的切换检查见
:doc:`monitor-upgrade`。

**状态持久化** ：:doc:`checkpoint` 说明快照内容、原子写与备份、
启动恢复流程与排查。:doc:`checkpoint-costs` 给出实测的可恢复范围和等待时间。
:doc:`handoff` 提供停机、拒绝放行与回切的值班步骤和隔离演练。
:doc:`zombie` 说明三个判定条件、三种处置策略
与 requeue 后旧作业上报的典型场景。

**安全** ：:doc:`security` 覆盖 TLS 、鉴权、作业口令、密钥轮换
与升级路径。

**日志与韧性** ：:doc:`logging` 说明日志级别、格式、落盘与审计
分流； :doc:`audit` 说明审计记录的字段、文件与查询方法；
:doc:`resilience` 说明异常策略、按 flow 的故障隔离与干净停机。

**参考与排查** ：:doc:`reference` 是环境变量、配置项、错误码与
退出码的总表； :doc:`troubleshooting` 按症状组织值班排查路径。
版本升级、下游配对和已验证范围见 :doc:`support-boundaries`。

.. toctree::
   :hidden:
   :maxdepth: 2

   packages
   deployment
   scheduling
   monitor-upgrade
   connect-config
   checkpoint
   checkpoint-costs
   reconciliation
   handoff
   zombie
   安全部署 <security>
   logging
   audit
   resilience
   reference
   troubleshooting
   support-boundaries
