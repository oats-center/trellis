//! Snapshot projection at the actual PostgreSQL effect lifecycle boundary.

use super::{fixture, PostgresAuthorizationStore, NOW};

#[tokio::test]
async fn read_only_snapshots_track_issued_authority_effects_and_completion() {
    let f = fixture().await;
    crate::platform::auth::tests::issue_authority(&f.store, &f.admission, None, NOW)
        .await
        .unwrap();
    let reader = PostgresAuthorizationStore::from_pool(
        f.store.pool().clone(),
        f.store.initial_signer().clone(),
        f.store.settings.clone(),
    )
    .await
    .unwrap();
    let snapshot = reader.telemetry_snapshot(NOW + 10).await.unwrap();
    assert!(snapshot.post_commit_pending > 0);
    assert_eq!(snapshot.post_commit_oldest_age_seconds, 10.0);
    let effects = f
        .store
        .claim_effects(256, NOW + 10, 30, false)
        .await
        .unwrap();
    let effect = effects
        .iter()
        .find(|effect| effect.kind == "authority_publish")
        .unwrap();
    // Claiming for delivery is not completion and must not erase backlog.
    assert_eq!(
        reader
            .telemetry_snapshot(NOW + 10)
            .await
            .unwrap()
            .post_commit_pending,
        snapshot.post_commit_pending
    );
    f.store.complete_effect(effect, NOW + 10).await.unwrap();
    assert_eq!(
        reader
            .telemetry_snapshot(NOW + 10)
            .await
            .unwrap()
            .post_commit_pending,
        snapshot.post_commit_pending - 1
    );
    // Drain through ordinary claims and acknowledgements, including successors
    // that only become claimable after their predecessor completes.
    for effect in effects
        .iter()
        .filter(|pending| pending.action_id != effect.action_id)
    {
        f.store.complete_effect(effect, NOW + 10).await.unwrap();
    }
    loop {
        let effects = f
            .store
            .claim_effects(256, NOW + 10, 30, false)
            .await
            .unwrap();
        if effects.is_empty() {
            break;
        }
        for effect in effects {
            f.store.complete_effect(&effect, NOW + 10).await.unwrap();
        }
    }
    let drained = reader.telemetry_snapshot(NOW + 20).await.unwrap();
    assert_eq!(drained.post_commit_pending, 0);
    assert_eq!(drained.post_commit_oldest_age_seconds, 0.0);
}
