# 韧性演练：重启迁移 / 游标接管 / 迟到确认

## 时间线

- [    23.5ms] broker opened at /tmp/broker-drill-aths5p9r; topic orders with 8 split logs
- [    97.5ms] retry of evt-777-key-0000-1 -> dedup=True same offset=0
- [    98.0ms] keyseg migration mig-6c7b8593c715 started; waiting for first key seal...
- [   108.1ms] first key sealed: key-0000 cut=480 -> p3
- [   109.2ms] persisted bounds before restart: 18 (sealed=18)
- [   117.7ms] broker closed (simulated restart)
- [   118.7ms] reopened: migration status=running phase=sweeping strategy=keyseg
- [   119.6ms] bounds recovered from disk: 19; sealed=19
- [   119.6ms] migration worker auto-resumed: True
- [   129.1ms] old consumer prefetched 16 messages (epochs=[1])
- [   130.0ms] cursor takeover: epoch -> 2, reclaimed leases=16
- [   132.1ms] new consumer fetched 16 messages; attempts=[2]
- [   132.8ms] late ack from old consumer for key-0000#1 (legacy:0): accepted=True stale_epoch=True
- [   506.7ms] migration finished: status=done phase=done
- [   510.0ms] reconcile ok=True; audit ok=True distinct=480/480 duplicate_processed=1

## 结论

- 重启后迁移状态：`running` / phase=`sweeping`，键边界从磁盘恢复 19 条，工作线程自动续跑：True
- 游标接管：epoch=2，回收旧消费者租约 16 条并允许重投
- 旧世代迟到确认：key-0000#1 被接受=True，标记 stale_epoch=True；幂等 ack 不破坏游标
- 顺序审计：ok=True，处理去重后 480/480，重复处理 1，边界违规 0
- 对账：ok=True，失败检查 []，迁移最终状态 `done`
