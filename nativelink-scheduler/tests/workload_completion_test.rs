use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use futures::StreamExt;
use nativelink_error::Error;
use nativelink_macro::nativelink_test;
use nativelink_scheduler::default_scheduler_factory::memory_awaited_action_db_factory;
use nativelink_scheduler::simple_scheduler_state_manager::SimpleSchedulerStateManager;
use nativelink_util::action_messages::{ActionResult, ActionStage, OperationId, WorkerId};
use nativelink_util::common::DigestInfo;
use nativelink_util::operation_state_manager::{
    ClientStateManager, MatchingEngineStateManager, OperationFilter, OperationStageFlags,
    UpdateOperationType, WorkerStateManager,
};
use opentelemetry::global;
use tokio::sync::Notify;
use utils::scheduler_utils::make_base_action_info;

#[path = "../../nativelink-util/tests/metrics_recorder.rs"]
mod metrics_recorder;
mod utils {
    pub(crate) mod scheduler_utils;
}

#[nativelink_test]
async fn one_completion_for_each_committed_operation_without_digest_cardinality()
-> Result<(), Error> {
    let recorder = metrics_recorder::Recorder::default();
    global::set_meter_provider(recorder.clone());
    let db = memory_awaited_action_db_factory(60, &Arc::new(Notify::new()), SystemTime::now);
    let manager = SimpleSchedulerStateManager::new(
        0,
        Duration::from_mins(1),
        Duration::from_mins(1),
        Duration::ZERO,
        db,
        SystemTime::now,
        None,
    );
    let worker = WorkerId::from("host-registration".to_string());
    for i in 0u32..2_100 {
        let mut hash = [0u8; 32];
        hash[..4].copy_from_slice(&i.to_le_bytes());
        let mut info = make_base_action_info(SystemTime::now(), DigestInfo::new(hash, 10));
        Arc::make_mut(&mut info)
            .platform_properties
            .insert("OSFamily".into(), "macos".into());
        let client = manager
            .add_action(OperationId::default(), info.clone())
            .await?;
        let second_client = manager.add_action(OperationId::default(), info).await?;
        let mut queued = MatchingEngineStateManager::filter_operations(
            manager.as_ref(),
            OperationFilter {
                stages: OperationStageFlags::Queued,
                ..Default::default()
            },
        )
        .await?;
        let operation = queued.next().await.expect("queued operation");
        assert!(
            queued.next().await.is_none(),
            "shared requests use one operation"
        );
        let id = operation.as_state().await?.0.client_operation_id.clone();
        drop(queued);
        manager.assign_operation(&id, Ok(&worker)).await?;
        let update = ActionStage::Completed(ActionResult {
            exit_code: 0,
            ..Default::default()
        });
        manager
            .update_operation(
                &id,
                &worker,
                UpdateOperationType::UpdateWithActionStage(update.clone()),
            )
            .await?;
        assert!(client.as_state().await?.0.stage.is_finished());
        assert!(second_client.as_state().await?.0.stage.is_finished());
        assert!(
            manager
                .update_operation(
                    &id,
                    &worker,
                    UpdateOperationType::UpdateWithActionStage(update)
                )
                .await
                .is_err()
        );
    }
    let samples = recorder.0.lock().unwrap();
    let completed: Vec<_> = samples
        .iter()
        .filter(|s| s.name == "execution.completed.count")
        .collect();
    assert_eq!(
        completed.iter().map(|s| s.value).sum::<f64>().to_bits(),
        2_100.0f64.to_bits()
    );
    let sets: HashSet<_> = completed.iter().map(|s| format!("{:?}", s.attrs)).collect();
    assert_eq!(sets.len(), 1, "different digests share one bounded series");
    assert!(completed.iter().all(|s| {
        s.attrs
            .iter()
            .all(|a| a.key.as_str() != "execution.action_digest")
    }));
    let waits = samples
        .iter()
        .filter(|s| s.name == "workload.queue.wait")
        .count();
    assert_eq!(waits, 2_100);
    Ok(())
}
