//! Recovery belongs to one saved revision. A restart never resubmits secrets,
//! rewrites the configuration, or reruns a state migration.
use super::*;
use tokio::time::{Duration, Instant};

const LIMIT: u32 = 3;
const STABLE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub(super) struct Recovery {
    revision: u64,
    failures: u32,
    started: Option<Instant>,
    last: Option<PluginFailure>,
}

impl Recovery {
    fn failed(&mut self, fault: PluginFailure) {
        self.last = Some(fault);
        self.started = None;
        self.failures = self.failures.saturating_add(1);
    }

    fn observe(&mut self, process: &dyn PluginProcess) {
        let Some(started) = self.started else { return };
        let ready = process.status() == "ready";
        // Use the actual failure instant when available. A delayed poll must
        // not turn a short-lived process into a stable one.
        let uptime = process
            .failure_uptime()
            .unwrap_or_else(|| started.elapsed());
        if uptime >= STABLE {
            self.failures = 0;
            self.last = None;
        }
        if !ready {
            self.failed(process.failure().unwrap_or(PluginFailure {
                code: "process_stopped",
                message: "插件进程意外停止",
            }));
        }
    }
}

impl PluginManager {
    pub(super) fn forget_recovery(&self, id: &str) {
        self.recovery
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(id);
    }

    pub(super) fn track_revision(&self, record: &PluginRecord) {
        if !record.enabled {
            self.forget_recovery(&record.id);
            return;
        }
        self.recovery
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                record.id.clone(),
                Recovery {
                    revision: record.revision,
                    failures: 0,
                    started: Some(Instant::now()),
                    last: None,
                },
            );
    }

    pub(super) fn failure_view(
        &self,
        record: &PluginRecord,
        status: &str,
    ) -> (Option<PluginFailure>, u32, bool) {
        let state = self
            .recovery
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&record.id)
            .filter(|s| s.revision == record.revision)
            .cloned();
        let Some(mut state) = state else {
            return (None, 0, false);
        };
        if let Some((_, process)) = self
            .active
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&record.id)
            .filter(|(revision, _)| *revision == record.revision)
        {
            state.observe(process.as_ref());
        }
        let paused = status != "ready" && state.failures >= LIMIT;
        (state.last, state.failures, paused)
    }

    // Caller holds changes, shared by update, uninstall, shutdown and recovery.
    pub(super) async fn launch(&self, record: &PluginRecord) {
        let artifact = self.store.artifact(&record.artifact_sha256).await;
        let catalog = artifact
            .as_ref()
            .ok()
            .and_then(|a| self.runtime.contributes_model_catalog(&a.info).ok())
            .unwrap_or(true);
        let result = async {
            let artifact = artifact.map_err(|_| PluginFailure {
                code: "artifact",
                message: "无法读取已安装的插件制品",
            })?;
            self.runtime
                .validate(record, &artifact.info, None)
                .await
                .map_err(|_| PluginFailure {
                    code: "validation",
                    message: "插件配置、平台或能力声明校验失败",
                })?;
            let process =
                self.runtime
                    .prepare(record, artifact)
                    .await
                    .map_err(|error| match error.message() {
                        "插件平台不兼容或制品不可执行" => PluginFailure {
                            code: "executable",
                            message: "插件平台不兼容或制品不可执行",
                        },
                        "插件进程启动或协议握手失败" => PluginFailure {
                            code: "handshake",
                            message: "插件进程启动或协议握手失败",
                        },
                        "插件注册失败" | "插件注册结果无效" | "插件注册结果与清单不符" => {
                            PluginFailure {
                                code: "registration",
                                message: "插件注册失败或与清单不符",
                            }
                        }
                        _ => PluginFailure {
                            code: "prepare",
                            message: "插件进程准备失败，请检查制品和宿主日志",
                        },
                    })?;
            if self
                .validate_candidate(record, Some(&process), catalog)
                .is_err()
            {
                process.stop().await;
                return Err(PluginFailure {
                    code: "catalog",
                    message: "插件模型目录或上游绑定不可用",
                });
            }
            Ok(process)
        }
        .await;
        if self.stopping.is_cancelled() {
            if let Ok(process) = result {
                self.retire(process);
            }
            return;
        }
        {
            let mut states = self
                .recovery
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(state) = states.get_mut(&record.id) {
                match result.as_ref() {
                    Ok(_) => state.started = Some(Instant::now()),
                    Err(failure) => {
                        state.failed(*failure);
                        tracing::warn!(instance_id = %record.id, code = failure.code, failures = state.failures, "插件启动失败");
                    }
                }
            }
        }
        self.publish_process(record, result.ok(), catalog);
    }

    pub(super) async fn restart_failed(
        &self,
        id: &str,
        revision: u64,
    ) -> Result<PluginView, AdminError> {
        let _guard = self.changes.lock().await;
        let record = self
            .store
            .list()
            .await?
            .into_iter()
            .find(|r| r.id == id)
            .ok_or_else(|| AdminError::not_found("插件实例不存在"))?;
        if self.stopping.is_cancelled()
            || !record.enabled
            || record.revision != revision
            || self.process(id, revision).is_ok()
        {
            return Err(AdminError::conflict(
                "插件已恢复、已停用或版本已变更，请刷新",
            ));
        }
        self.track_revision(&record);
        self.launch(&record).await;
        self.view(record).await
    }

    pub(super) async fn recover_failed(&self) {
        let Ok(_guard) = self.changes.try_lock() else {
            return;
        };
        let pending: BTreeMap<_, _> = {
            let active = self
                .active
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut states = self
                .recovery
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (id, (revision, process)) in active.iter() {
                if let Some(state) = states.get_mut(id).filter(|s| s.revision == *revision) {
                    state.observe(process.as_ref());
                }
            }
            states
                .iter()
                .filter(|(_, s)| s.started.is_none() && s.failures < LIMIT)
                .map(|(id, state)| (id.clone(), state.revision))
                .collect()
        };
        if pending.is_empty() || self.stopping.is_cancelled() {
            return;
        }
        let Ok(records) = self.store.list().await else {
            tracing::warn!("插件自动恢复无法读取实例列表");
            return;
        };
        for record in records {
            if self.stopping.is_cancelled() {
                return;
            }
            if record.enabled && pending.get(&record.id) == Some(&record.revision) {
                self.launch(&record).await;
            }
        }
    }
}
