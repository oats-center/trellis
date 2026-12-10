//! PostgreSQL projection checks following real policy mutations and catalog acceptance.

use super::{fixture, mutation, policy, AuthError, PolicyMutation, NOW};
use crate::platform::auth::rpc_policy::{
    assign_role, delete_role, grant_capability, put_role, read_assignments, read_capabilities,
    read_effective_access, read_grants, read_role, read_roles, revoke_assignment, revoke_grant,
};
use trellis_runtime_apis::__types::{trellis::*, CursorQuery};

#[tokio::test]
async fn omitted_role_id_is_generated_once_and_replay_does_not_overwrite_an_update() {
    let f = fixture().await;
    let input = AuthRolePutRequest {
        tenant_id: None,
        role_id: None,
        expected_revision: 0.into(),
        title: "Reviewers".to_string().into(),
        description: "Read documents".to_string().into(),
        capability_ids: vec![f.read.clone().into()],
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
        assign_to_new_users: false,
    };
    let identity = mutation(&f.admin, &input);
    let created = put_role(&f.store, &identity, &input, NOW).await.unwrap();
    let role_id = created.role.role_id.to_string();
    let update = AuthRolePutRequest {
        tenant_id: None,
        role_id: Some(role_id.parse().unwrap()),
        expected_revision: 1.into(),
        title: "Editors".to_string().into(),
        description: "Write documents".to_string().into(),
        capability_ids: vec![f.write.clone().into()],
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
        assign_to_new_users: false,
    };
    put_role(&f.store, &mutation(&f.admin, &update), &update, NOW + 1)
        .await
        .unwrap();
    assert_eq!(
        put_role(&f.store, &identity, &input, NOW + 2)
            .await
            .unwrap(),
        created
    );
    let current = read_role(&mut f.store.pool().acquire().await.unwrap(), &role_id)
        .await
        .unwrap();
    assert_eq!(current.title, "Editors");
    assert_eq!(current.capabilities[0].capability_id.as_ref(), f.write);
    let listed = read_roles(
        &mut f.store.pool().acquire().await.unwrap(),
        &AuthPageRequest {
            tenant_id: None,
            page: None,
            search: Some("Editors".to_string().into()),
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(listed.items.len(), 1);
    let delete = AuthRoleDeleteRequest {
        role_id: role_id.parse().unwrap(),
        expected_revision: AuthRevision(2.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let deletion_identity = mutation(&f.admin, &delete);
    let deleted = delete_role(&f.store, &deletion_identity, &delete, NOW + 3)
        .await
        .unwrap();
    assert_eq!(
        put_role(&f.store, &identity, &input, NOW + 4)
            .await
            .unwrap(),
        created
    );
    assert_eq!(
        delete_role(&f.store, &deletion_identity, &delete, NOW + 4)
            .await
            .unwrap(),
        deleted
    );
    assert!(matches!(
        read_role(&mut f.store.pool().acquire().await.unwrap(), &role_id).await,
        Err(AuthError::NotFound(_))
    ));
}

#[tokio::test]
async fn assignment_ids_survive_updates_replay_after_revoke_and_reject_stale_tuple_ids() {
    let f = fixture().await;
    let role = AuthRolePutRequest {
        tenant_id: None,
        role_id: None,
        expected_revision: 0.into(),
        title: "Reviewers".to_string().into(),
        description: "Read".to_string().into(),
        capability_ids: vec![f.read.clone().into()],
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
        assign_to_new_users: false,
    };
    let role_id = put_role(&f.store, &mutation(&f.admin, &role), &role, NOW)
        .await
        .unwrap()
        .role
        .role_id;
    let assign = AuthRoleAssignRequest {
        principal_id: f.principal.parse().unwrap(),
        role_id,
        expected_revision: 0.into(),
        expires_at: None,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let identity = mutation(&f.admin, &assign);
    let initial = assign_role(&f.store, &identity, &assign, NOW)
        .await
        .unwrap();
    let update = AuthRoleAssignRequest {
        expected_revision: 1.into(),
        expires_at: Some(
            time::OffsetDateTime::from_unix_timestamp(NOW + 20)
                .unwrap()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap()
                .parse()
                .unwrap(),
        ),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..assign.clone()
    };
    let updated = assign_role(&f.store, &mutation(&f.admin, &update), &update, NOW + 1)
        .await
        .unwrap();
    assert_eq!(
        updated.assignment.assignment_id,
        initial.assignment.assignment_id
    );
    assert_eq!(updated.assignment.expires_at, update.expires_at);
    assert_eq!(
        assign_role(&f.store, &identity, &assign, NOW + 2)
            .await
            .unwrap(),
        initial
    );
    let revoke = AuthRoleRevokeRequest {
        assignment_id: updated.assignment.assignment_id,
        expected_revision: AuthRevision(2.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let revoke_identity = mutation(&f.admin, &revoke);
    let revoked = revoke_assignment(&f.store, &revoke_identity, &revoke, NOW + 2)
        .await
        .unwrap();
    let recreated_input = AuthRoleAssignRequest {
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..assign.clone()
    };
    let recreated = assign_role(
        &f.store,
        &mutation(&f.admin, &recreated_input),
        &recreated_input,
        NOW + 3,
    )
    .await
    .unwrap();
    assert_ne!(
        recreated.assignment.assignment_id,
        initial.assignment.assignment_id
    );
    assert_eq!(
        revoke_assignment(&f.store, &revoke_identity, &revoke, NOW + 4)
            .await
            .unwrap(),
        revoked
    );
    assert_eq!(
        assign_role(&f.store, &identity, &assign, NOW + 4)
            .await
            .unwrap(),
        initial
    );
    let stale = AuthRoleRevokeRequest {
        expected_revision: AuthRevision(1.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..revoke
    };
    assert!(matches!(
        revoke_assignment(&f.store, &mutation(&f.admin, &stale), &stale, NOW + 4).await,
        Err(AuthError::NotFound(_))
    ));
    let listed = read_assignments(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &AuthRoleAssignmentsListRequest {
            principal_id: Some(assign.principal_id),
            role_id: Some(role_id),
            page: None,
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(listed.items, vec![recreated.assignment.clone()]);
    // A deleted/re-created role must not redirect an older assignment ID to
    // the new role generation, even when both tuple revisions are one.
    let deleted_role = AuthRoleDeleteRequest {
        role_id,
        expected_revision: AuthRevision(1.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    delete_role(
        &f.store,
        &mutation(&f.admin, &deleted_role),
        &deleted_role,
        NOW + 5,
    )
    .await
    .unwrap();
    let new_role = AuthRolePutRequest {
        role_id: Some(role_id),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..role
    };
    put_role(&f.store, &mutation(&f.admin, &new_role), &new_role, NOW + 6)
        .await
        .unwrap();
    let new_assignment = AuthRoleAssignRequest {
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..recreated_input
    };
    let current = assign_role(
        &f.store,
        &mutation(&f.admin, &new_assignment),
        &new_assignment,
        NOW + 6,
    )
    .await
    .unwrap();
    assert_ne!(
        current.assignment.role_identity_generation,
        recreated.assignment.role_identity_generation
    );
    let old_generation = AuthRoleRevokeRequest {
        assignment_id: recreated.assignment.assignment_id,
        expected_revision: AuthRevision(1.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    assert!(matches!(
        revoke_assignment(
            &f.store,
            &mutation(&f.admin, &old_generation),
            &old_generation,
            NOW + 7
        )
        .await,
        Err(AuthError::Conflict(_))
    ));
    let remaining = read_assignments(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &AuthRoleAssignmentsListRequest {
            principal_id: Some(new_assignment.principal_id),
            role_id: Some(new_assignment.role_id),
            page: None,
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert!(remaining.items.contains(&current.assignment));
}

#[tokio::test]
async fn policy_lists_apply_filters_and_resume_without_duplicating_items() {
    let f = fixture().await;
    let mut assignments = Vec::new();
    for capability in [&f.read, &f.write] {
        let role = AuthRolePutRequest {
            tenant_id: None,
            role_id: None,
            expected_revision: 0.into(),
            title: "Team".to_string().into(),
            description: "Access".to_string().into(),
            capability_ids: vec![capability.clone().into()],
            idempotency_key: trellis_protocol::model::Ulid::generate_for(
                trellis_protocol::model::IdKind::IdempotencyKey,
            )
            .into(),
            extra: Default::default(),
            assign_to_new_users: false,
        };
        let role_id = put_role(&f.store, &mutation(&f.admin, &role), &role, NOW)
            .await
            .unwrap()
            .role
            .role_id;
        let input = AuthRoleAssignRequest {
            principal_id: f.principal.parse().unwrap(),
            role_id,
            expected_revision: 0.into(),
            expires_at: None,
            idempotency_key: trellis_protocol::model::Ulid::generate_for(
                trellis_protocol::model::IdKind::IdempotencyKey,
            )
            .into(),
            extra: Default::default(),
        };
        assignments.push(
            assign_role(&f.store, &mutation(&f.admin, &input), &input, NOW)
                .await
                .unwrap()
                .assignment,
        );
    }
    assignments.sort_by_key(|left| left.assignment_id);
    let input = AuthRoleAssignmentsListRequest {
        principal_id: Some(f.principal.parse().unwrap()),
        role_id: None,
        page: Some(CursorQuery {
            cursor: None,
            limit: Some(1),
        }),
        extra: Default::default(),
    };
    let first = read_assignments(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &input,
    )
    .await
    .unwrap();
    let second = read_assignments(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &AuthRoleAssignmentsListRequest {
            page: Some(CursorQuery {
                cursor: first.page.next_cursor.clone(),
                limit: Some(1),
            }),
            ..input
        },
    )
    .await
    .unwrap();
    assert_eq!(first.items, vec![assignments[0].clone()]);
    assert_eq!(second.items, vec![assignments[1].clone()]);
    assert!(second.page.next_cursor.is_none());
    let filtered = read_assignments(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &AuthRoleAssignmentsListRequest {
            principal_id: Some(f.principal.parse().unwrap()),
            role_id: Some(assignments[1].role_id),
            page: None,
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(filtered.items, vec![assignments[1].clone()]);

    let input = AuthCapabilityGrantsListRequest {
        principal_id: Some(f.principal.parse().unwrap()),
        capability_id: None,
        page: Some(CursorQuery {
            cursor: None,
            limit: Some(1),
        }),
        extra: Default::default(),
    };
    let first = read_grants(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &input,
    )
    .await
    .unwrap();
    let second = read_grants(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &AuthCapabilityGrantsListRequest {
            page: Some(CursorQuery {
                cursor: first.page.next_cursor.clone(),
                limit: Some(1),
            }),
            ..input
        },
    )
    .await
    .unwrap();
    assert_eq!(first.items.len(), 1);
    assert_eq!(second.items.len(), 1);
    assert_ne!(first.items[0].grant_id, second.items[0].grant_id);
    assert!(second.page.next_cursor.is_none());
    let filtered = read_grants(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &AuthCapabilityGrantsListRequest {
            principal_id: Some(f.principal.parse().unwrap()),
            capability_id: Some(f.read.clone().into()),
            page: None,
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(filtered.items.len(), 1);
    assert_eq!(filtered.items[0].capability.capability_id.as_ref(), f.read);
    let access = read_effective_access(
        &mut f.store.pool().acquire().await.unwrap(),
        &f.principal,
        NOW,
    )
    .await
    .unwrap();
    let read = access
        .capabilities
        .iter()
        .find(|capability| capability.definition.identity.capability_id.as_ref() == f.read)
        .unwrap();
    assert!(read
        .sources
        .iter()
        .any(|source| source.grant_id.as_ref() == Some(&filtered.items[0].grant_id)));
}

#[tokio::test]
async fn grant_ids_survive_updates_replay_after_revoke_and_reject_stale_tuple_ids() {
    let f = fixture().await;
    let principal = crate::platform::auth::tests::create_user(&f.store, &f.admin, NOW).await;
    let grant = AuthCapabilityGrantRequest {
        principal_id: principal.parse().unwrap(),
        capability_id: f.read.clone().into(),
        expected_revision: 0.into(),
        expires_at: None,
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let identity = mutation(&f.admin, &grant);
    let initial = grant_capability(&f.store, &identity, &grant, NOW)
        .await
        .unwrap();
    let update = AuthCapabilityGrantRequest {
        expected_revision: 1.into(),
        expires_at: Some(
            time::OffsetDateTime::from_unix_timestamp(NOW + 20)
                .unwrap()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap()
                .parse()
                .unwrap(),
        ),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..grant.clone()
    };
    let updated = grant_capability(&f.store, &mutation(&f.admin, &update), &update, NOW + 1)
        .await
        .unwrap();
    assert_eq!(updated.grant.grant_id, initial.grant.grant_id);
    assert_eq!(updated.grant.expires_at, update.expires_at);
    assert_eq!(
        grant_capability(&f.store, &identity, &grant, NOW + 2)
            .await
            .unwrap(),
        initial
    );
    let revoke = AuthCapabilityRevokeRequest {
        grant_id: updated.grant.grant_id,
        expected_revision: AuthRevision(2.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
    };
    let revoke_identity = mutation(&f.admin, &revoke);
    let revoked = revoke_grant(&f.store, &revoke_identity, &revoke, NOW + 2)
        .await
        .unwrap();
    let recreated_input = AuthCapabilityGrantRequest {
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..grant.clone()
    };
    let recreated = grant_capability(
        &f.store,
        &mutation(&f.admin, &recreated_input),
        &recreated_input,
        NOW + 3,
    )
    .await
    .unwrap();
    assert_ne!(recreated.grant.grant_id, initial.grant.grant_id);
    assert_eq!(
        revoke_grant(&f.store, &revoke_identity, &revoke, NOW + 4)
            .await
            .unwrap(),
        revoked
    );
    assert_eq!(
        grant_capability(&f.store, &identity, &grant, NOW + 4)
            .await
            .unwrap(),
        initial
    );
    let stale = AuthCapabilityRevokeRequest {
        expected_revision: AuthRevision(1.into()),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..revoke
    };
    assert!(matches!(
        revoke_grant(&f.store, &mutation(&f.admin, &stale), &stale, NOW + 4).await,
        Err(AuthError::NotFound(_))
    ));
    let listed = read_grants(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &AuthCapabilityGrantsListRequest {
            principal_id: Some(grant.principal_id),
            capability_id: Some(grant.capability_id),
            page: None,
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(listed.items, vec![recreated.grant]);
}

#[tokio::test]
async fn role_queries_follow_updates_paginate_and_hide_deleted_definitions() {
    let f = fixture().await;
    let mut ids = vec![
        trellis_protocol::model::IdKind::Role.generate(),
        trellis_protocol::model::IdKind::Role.generate(),
    ];
    ids.sort();
    for role_id in &ids {
        policy(
            &f.store,
            &f.admin,
            PolicyMutation::RolePut {
                role_id: role_id.clone(),
                expected_revision: 0,
                title: "Reviewers".into(),
                description: "May read documents".into(),
                capabilities: vec![f.read.clone()],
            },
            NOW,
        )
        .await;
    }
    let input = AuthPageRequest {
        tenant_id: None,
        page: Some(CursorQuery {
            cursor: None,
            limit: Some(1),
        }),
        search: Some("REVIEW".to_string().into()),
        extra: Default::default(),
    };
    let first = read_roles(&mut f.store.pool().acquire().await.unwrap(), &input)
        .await
        .unwrap();
    assert_eq!(first.items.len(), 1);
    assert_eq!(first.items[0].role_id.to_string(), ids[0]);
    assert_eq!(
        first.items[0].capabilities[0].capability_id.as_ref(),
        f.read
    );
    let second = read_roles(
        &mut f.store.pool().acquire().await.unwrap(),
        &AuthPageRequest {
            page: Some(CursorQuery {
                cursor: first.page.next_cursor,
                limit: Some(1),
            }),
            ..input
        },
    )
    .await
    .unwrap();
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.items[0].role_id.to_string(), ids[1]);
    assert!(second.page.next_cursor.is_none());

    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RolePut {
            role_id: ids[0].clone(),
            expected_revision: 1,
            title: "Editors".into(),
            description: "May write documents".into(),
            capabilities: vec![f.write.clone()],
        },
        NOW + 1,
    )
    .await;
    let updated = read_role(&mut f.store.pool().acquire().await.unwrap(), &ids[0])
        .await
        .unwrap();
    assert_eq!(updated.title, "Editors");
    assert_eq!(updated.capabilities.len(), 1);
    assert_eq!(updated.capabilities[0].capability_id.as_ref(), f.write);
    let searched = read_roles(
        &mut f.store.pool().acquire().await.unwrap(),
        &AuthPageRequest {
            tenant_id: None,
            page: None,
            search: Some("editors".to_string().into()),
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(searched.items, vec![updated]);
    policy(
        &f.store,
        &f.admin,
        PolicyMutation::RoleDelete {
            role_id: ids[0].clone(),
            expected_revision: 2,
        },
        NOW + 2,
    )
    .await;
    assert!(matches!(
        read_role(&mut f.store.pool().acquire().await.unwrap(), &ids[0]).await,
        Err(AuthError::NotFound(_))
    ));
    let listed = read_roles(
        &mut f.store.pool().acquire().await.unwrap(),
        &AuthPageRequest {
            tenant_id: None,
            page: None,
            search: Some("REVIEW".to_string().into()),
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(listed.items.len(), 1);
    assert_eq!(listed.items[0].role_id.to_string(), ids[1]);
}

#[tokio::test]
async fn catalog_and_effective_access_project_accepted_actions_and_expiring_paths() {
    let f = fixture().await;
    let catalog = read_capabilities(
        &mut f.store.pool().acquire().await.unwrap(),
        f.store.tenant_id(),
        &AuthCapabilitiesListRequest {
            api_id: Some(f.api.clone().into()),
            page: None,
            search: Some("read".to_string().into()),
            extra: Default::default(),
        },
    )
    .await
    .unwrap();
    assert_eq!(catalog.items.len(), 1);
    assert_eq!(catalog.items[0].identity.capability_id.as_ref(), f.read);
    assert_eq!(catalog.items[0].allows.len(), 1);
    assert_eq!(catalog.items[0].allows[0].name.as_ref(), "Get");

    policy(
        &f.store,
        &f.admin,
        PolicyMutation::CapabilityGrant {
            principal_id: f.principal.clone(),
            capability_id: f.read.clone(),
            expected_revision: 1,
            expires_at: Some(NOW + 10),
        },
        NOW,
    )
    .await;
    let before = read_effective_access(
        &mut f.store.pool().acquire().await.unwrap(),
        &f.principal,
        NOW,
    )
    .await
    .unwrap();
    assert!(before
        .capabilities
        .iter()
        .any(
            |cap| cap.definition.identity.capability_id.as_ref() == f.read
                && cap.expires_at.is_some()
        ));
    let after = read_effective_access(
        &mut f.store.pool().acquire().await.unwrap(),
        &f.principal,
        NOW + 10,
    )
    .await
    .unwrap();
    assert!(!after
        .capabilities
        .iter()
        .any(|cap| cap.definition.identity.capability_id.as_ref() == f.read));
    assert!(after
        .capabilities
        .iter()
        .any(|cap| cap.definition.identity.capability_id.as_ref() == f.write));
}

#[tokio::test]
async fn roles_marked_for_new_users_are_given_to_users_created_afterwards() {
    let f = fixture().await;
    let role = |title: &str, capability: &str, assign_to_new_users: bool| AuthRolePutRequest {
        tenant_id: None,
        role_id: None,
        expected_revision: 0.into(),
        title: title.to_string().into(),
        description: String::new().into(),
        capability_ids: vec![capability.to_string().into()],
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
        assign_to_new_users,
    };
    let base = role("Members", &f.read, true);
    let base = put_role(&f.store, &mutation(&f.admin, &base), &base, NOW)
        .await
        .unwrap();
    assert!(base.role.assign_to_new_users);
    let other = role("Editors", &f.write, false);
    put_role(&f.store, &mutation(&f.admin, &other), &other, NOW)
        .await
        .unwrap();
    let create = |username: &str, now: i64| {
        let f = &f;
        let username = username.to_string();
        async move {
            let input = AuthUserCreateRequest {
                user_id: None,
                given_name: None,
                family_name: None,
                email: None,
                username: username.clone().into(),
                display_name: username.into(),
                password: None,
                identities: None,
                tenant_id: None,
                initial_role_ids: None,
                idempotency_key: trellis_protocol::model::Ulid::generate_for(
                    trellis_protocol::model::IdKind::IdempotencyKey,
                )
                .into(),
                extra: Default::default(),
            };
            let user = crate::platform::auth::rpc_users::create_user(
                &f.store,
                &mutation(&f.admin, &input),
                &input,
                now,
            )
            .await
            .unwrap()
            .user
            .principal_id
            .to_string();
            let access =
                read_effective_access(&mut f.store.pool().acquire().await.unwrap(), &user, now)
                    .await
                    .unwrap();
            // Every user also holds their own account's capabilities; only what
            // a role gives is in question here.
            access
                .capabilities
                .iter()
                .filter(|capability| {
                    capability
                        .sources
                        .iter()
                        .any(|source| source.kind == AuthCapabilitySourceKind::Role)
                })
                .map(|capability| capability.definition.identity.capability_id.to_string())
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(create("first", NOW + 1).await, vec![f.read.clone()]);
    // Unmarking the role stops it reaching later users.
    let unmarked = AuthRolePutRequest {
        role_id: Some(base.role.role_id),
        expected_revision: 1.into(),
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        ..role("Members", &f.read, false)
    };
    put_role(&f.store, &mutation(&f.admin, &unmarked), &unmarked, NOW + 2)
        .await
        .unwrap();
    assert!(create("second", NOW + 3).await.is_empty());
}

/// A create refused because the record is saved says whether it still gives
/// access. An expired role or grant names when it ended and the revision to
/// update, and updating that revision gives the access back.
#[tokio::test]
async fn expired_assignments_and_grants_say_so_and_renew_at_their_revision() {
    let f = fixture().await;
    let principal = crate::platform::auth::tests::create_user(&f.store, &f.admin, NOW).await;
    let role = AuthRolePutRequest {
        tenant_id: None,
        role_id: None,
        expected_revision: 0.into(),
        title: "Writers".to_string().into(),
        description: "Write".to_string().into(),
        capability_ids: vec![f.write.clone().into()],
        idempotency_key: trellis_protocol::model::Ulid::generate_for(
            trellis_protocol::model::IdKind::IdempotencyKey,
        )
        .into(),
        extra: Default::default(),
        assign_to_new_users: false,
    };
    let role_id = put_role(&f.store, &mutation(&f.admin, &role), &role, NOW)
        .await
        .unwrap()
        .role
        .role_id
        .to_string();
    let until = Some(NOW + 10);
    let assign = |expected_revision, expires_at, now| {
        let f = &f;
        let command = PolicyMutation::RoleAssign {
            principal_id: principal.clone(),
            role_id: role_id.clone(),
            expected_revision,
            expires_at,
        };
        async move {
            let m = mutation(&f.admin, &command);
            super::apply_policy(&f.store, &m, &command, now).await
        }
    };
    let grant = |expected_revision, expires_at, now| {
        let f = &f;
        let command = PolicyMutation::CapabilityGrant {
            principal_id: principal.clone(),
            capability_id: f.read.clone(),
            expected_revision,
            expires_at,
        };
        async move {
            let m = mutation(&f.admin, &command);
            super::apply_policy(&f.store, &m, &command, now).await
        }
    };
    let holds = |capability: &str, now: i64| {
        let f = &f;
        let principal = &principal;
        let capability = capability.to_owned();
        async move {
            read_effective_access(&mut f.store.pool().acquire().await.unwrap(), principal, now)
                .await
                .unwrap()
                .capabilities
                .iter()
                .any(|cap| cap.definition.identity.capability_id.as_ref() == capability)
        }
    };
    let refusal = |result: Result<u64, AuthError>| match result {
        Err(AuthError::Invalid(message)) => message,
        other => panic!("expected a refusal, got {other:?}"),
    };
    assert_eq!(assign(0, until, NOW).await.unwrap(), 1);
    assert_eq!(grant(0, until, NOW).await.unwrap(), 1);

    // While they last, a second create says the access is already there.
    assert_eq!(
        refusal(assign(0, None, NOW + 5).await),
        format!("{principal} already has role {role_id}")
    );
    assert_eq!(
        refusal(grant(0, None, NOW + 5).await),
        format!("{principal} already has capability {}", f.read)
    );

    // Once they end, the refusal says so and names the revision to update.
    assert!(!holds(&f.write, NOW + 20).await && !holds(&f.read, NOW + 20).await);
    let ended = time::OffsetDateTime::from_unix_timestamp(NOW + 10)
        .unwrap()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    assert_eq!(
        refusal(assign(0, None, NOW + 20).await),
        format!("{principal}'s role {role_id} expired at {ended}; renew it by updating revision 1")
    );
    assert_eq!(
        refusal(grant(0, None, NOW + 20).await),
        format!(
            "{principal}'s capability {} expired at {ended}; renew it by updating revision 1",
            f.read
        )
    );

    // Updating that revision renews them.
    assert_eq!(assign(1, None, NOW + 20).await.unwrap(), 2);
    assert_eq!(grant(1, Some(NOW + 100), NOW + 20).await.unwrap(), 2);
    assert!(holds(&f.write, NOW + 30).await && holds(&f.read, NOW + 30).await);
}
