use std::time::Duration;

use async_nats::jetstream::{self, stream};

use crate::health::{
    DEFAULT_TRANSPORT_RETENTION_HOURS, HEALTH_STATUS_SUBJECT, HEALTH_STREAM, HEALTH_SUBJECT,
};
use crate::supervisor::RuntimeError;
use crate::{RuntimeConfig, RuntimeMode, SubsystemName};
use trellis_events_runtime::{DLQ_STREAM, DLQ_SUBJECTS, REPLAY_STREAM, REPLAY_SUBJECTS};

pub(crate) const EVENT_STREAM: &str = "trellis";
pub(crate) const AUTH_STREAM: &str = "TRELLIS_AUTH_NOTICES";
const LEGACY_HEARTBEAT: &str = "events.v1.dHJlbGxpcy5oZWFsdGhAdjE.Heartbeat";
pub(crate) const JOBS_STREAM: &str = "JOBS";
pub(crate) const JOBS_WORK_STREAM: &str = "JOBS_WORK";
pub(crate) const JOBS_ADVISORIES_STREAM: &str = "JOBS_ADVISORIES";

/// How long the Jobs streams keep a job past `[jobs] history_retention_days`.
///
/// The hourly Jobs retention pass expires a job no worker claimed within the
/// retention; the margin lets that record land while the job's work and its
/// lifecycle are still in the streams, even across a day of Jobs downtime.
pub(crate) const JOBS_STREAM_GRACE: Duration = days(1);

pub(crate) const fn days(days: u32) -> Duration {
    Duration::from_secs(days as u64 * 24 * 60 * 60)
}

#[derive(Clone, Debug)]
pub(crate) struct ExpectedRuntimeResources {
    streams: Vec<stream::Config>,
}

impl ExpectedRuntimeResources {
    pub(crate) fn for_mode(
        mode: RuntimeMode,
        config: &RuntimeConfig,
        storage: stream::StorageType,
    ) -> Self {
        let subsystems = mode.subsystems();
        let mut streams = Vec::new();
        if subsystems.contains(&SubsystemName::Platform)
            || subsystems.contains(&SubsystemName::Events)
        {
            streams.push(event_stream_config(config));
        }
        if subsystems.contains(&SubsystemName::Platform) {
            streams.push(stream::Config {
                name: AUTH_STREAM.into(),
                subjects: vec![format!(
                    "auth.v1.{}.>",
                    trellis_protocol::encode_subject_token("trellis.auth@v1")
                )],
                max_age: days(7),
                ..Default::default()
            });
        }
        if subsystems.contains(&SubsystemName::Events) {
            streams.extend(events_stream_configs(config));
        }
        if subsystems.contains(&SubsystemName::Jobs) {
            streams.extend(jobs_stream_configs(config));
            if !subsystems.contains(&SubsystemName::Events) {
                streams.push(advisory_stream_config(config));
            }
        }
        if subsystems.contains(&SubsystemName::Health) {
            streams.push(health_stream_config(config));
        }
        let replicas = config.jetstream_replicas();
        for stream in &mut streams {
            stream.storage = storage;
            stream.num_replicas = replicas;
        }
        Self { streams }
    }

    pub(crate) fn streams(&self) -> &[stream::Config] {
        &self.streams
    }

    /// Creates each missing stream and converges each existing one, in order.
    ///
    /// A stream JetStream refuses for lack of room is reported through
    /// `shortages`, with the numbers, and fails with
    /// [`RuntimeError::JetStreamExhausted`], which the caller retries.
    pub(crate) async fn converge_streams(
        &self,
        client: async_nats::Client,
        shortages: &crate::capacity::Shortages,
    ) -> Result<(), RuntimeError> {
        let jetstream = jetstream::new(client.clone());
        for expected in &self.streams {
            let resource = format!("stream {}", expected.name);
            match Self::converge_stream(&jetstream, expected).await {
                Ok(()) => shortages.recovered(&resource),
                Err(RuntimeError::Nats(error)) => {
                    let Some(exhaustion) = crate::capacity::exhaustion_in(&error) else {
                        return Err(RuntimeError::Nats(error));
                    };
                    let wanted = u64::try_from(expected.max_bytes)
                        .ok()
                        .filter(|bytes| *bytes > 0);
                    return Err(RuntimeError::JetStreamExhausted(
                        shortages
                            .refused(&client, &resource, exhaustion, wanted, &error)
                            .await,
                    ));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    async fn converge_stream(
        jetstream: &jetstream::Context,
        expected: &stream::Config,
    ) -> Result<(), RuntimeError> {
        match jetstream.get_stream(&expected.name).await {
            Ok(mut stream) => {
                let info = stream
                    .info()
                    .await
                    .map_err(|error| RuntimeError::Nats(error.to_string()))?;
                if let Some(update) = stream_update(&info.config, expected).map_err(|reason| {
                    RuntimeError::IncompatibleResource {
                        name: expected.name.clone(),
                        reason,
                    }
                })? {
                    jetstream
                        .update_stream(update)
                        .await
                        .map_err(|error| RuntimeError::Nats(error.to_string()))?;
                }
            }
            Err(_) => {
                jetstream
                    .create_stream(expected.clone())
                    .await
                    .map_err(|error| RuntimeError::Nats(error.to_string()))?;
            }
        }
        Ok(())
    }
}

fn stream_update(
    actual: &stream::Config,
    expected: &stream::Config,
) -> Result<Option<stream::Config>, &'static str> {
    // Detach only the shipped heartbeat source. Updating the same stream
    // preserves its sequence space, retained samples and durable cursor.
    let migrate_health = expected.name == HEALTH_STREAM
        && actual.subjects.is_empty()
        && actual.sources.as_deref()
            == Some(
                &[stream::Source {
                    name: EVENT_STREAM.into(),
                    filter_subject: Some(LEGACY_HEARTBEAT.into()),
                    ..Default::default()
                }][..],
            );
    if actual.name != expected.name
        || (!migrate_health
            && (actual.subjects != expected.subjects || actual.sources != expected.sources))
        || actual.retention != expected.retention
        || actual.discard != expected.discard
    {
        return Err("stream identity, subjects, retention, or discard policy differs");
    }

    if matches!(
        expected.name.as_str(),
        JOBS_ADVISORIES_STREAM | REPLAY_STREAM | DLQ_STREAM
    ) && actual.discard_new_per_subject != expected.discard_new_per_subject
    {
        return Err("per-subject discard policy differs");
    }

    if !matches!(
        expected.name.as_str(),
        EVENT_STREAM
            | AUTH_STREAM
            | HEALTH_STREAM
            | JOBS_STREAM
            | JOBS_WORK_STREAM
            | JOBS_ADVISORIES_STREAM
            | REPLAY_STREAM
            | DLQ_STREAM
    ) {
        return Err("stream is not owned by the runtime");
    }

    // The configured limits are the retention policy: an existing stream
    // takes them in place in either direction, and JetStream removes only what
    // the new policy no longer keeps.
    // JetStream reports an unset count or size limit as -1.
    let unlimited = |limit: i64| if limit == 0 { -1 } else { limit };
    let mut update = actual.clone();
    update.max_age = expected.max_age;
    update.max_messages = unlimited(expected.max_messages);
    update.max_messages_per_subject = unlimited(expected.max_messages_per_subject);
    update.max_bytes = unlimited(expected.max_bytes);
    if migrate_health {
        update.sources = None;
        update.subjects.clone_from(&expected.subjects);
    }
    let mut changed = migrate_health
        || update.max_age != actual.max_age
        || update.max_messages != actual.max_messages
        || update.max_messages_per_subject != actual.max_messages_per_subject
        || update.max_bytes != actual.max_bytes;

    if actual.allow_direct != expected.allow_direct {
        if expected.allow_direct {
            update.allow_direct = true;
            changed = true;
        } else {
            return Err("direct access cannot be disabled");
        }
    }

    let expected_replicas = expected.num_replicas.max(1);
    if actual.num_replicas != expected_replicas {
        update.num_replicas = expected_replicas;
        changed = true;
    }

    Ok(changed.then_some(update))
}

pub(crate) fn stream_is_compatible(actual: &stream::Config, expected: &stream::Config) -> bool {
    stream_update(actual, expected).is_ok()
}

fn event_stream_config(config: &RuntimeConfig) -> stream::Config {
    stream::Config {
        name: EVENT_STREAM.to_owned(),
        subjects: vec!["events.>".to_owned()],
        retention: stream::RetentionPolicy::Limits,
        storage: stream::StorageType::File,
        discard: stream::DiscardPolicy::Old,
        max_age: days(config.events_history_retention_days()),
        ..Default::default()
    }
}

/// The `JOBS` lifecycle and `JOBS_WORK` streams keep `[jobs]
/// history_retention_days` plus [`JOBS_STREAM_GRACE`]. Settled jobs live on in
/// the Jobs projection, and replay of a dead job reads its payload from there,
/// so the age bounds only stream-read history and work nobody consumed; the
/// Jobs retention pass expires such a job before the grace runs out.
fn jobs_stream_configs(config: &RuntimeConfig) -> [stream::Config; 2] {
    let max_age = days(config.jobs_history_retention_days()) + JOBS_STREAM_GRACE;
    [
        stream::Config {
            name: JOBS_STREAM.to_owned(),
            subjects: vec!["trellis.jobs.>".to_owned()],
            retention: stream::RetentionPolicy::Limits,
            storage: stream::StorageType::File,
            discard: stream::DiscardPolicy::Old,
            max_age,
            max_messages: -1,
            max_messages_per_subject: -1,
            max_bytes: -1,
            allow_direct: true,
            ..Default::default()
        },
        stream::Config {
            name: JOBS_WORK_STREAM.to_owned(),
            subjects: vec!["trellis.work.>".to_owned()],
            retention: stream::RetentionPolicy::WorkQueue,
            storage: stream::StorageType::File,
            discard: stream::DiscardPolicy::Old,
            max_age,
            max_messages: -1,
            max_messages_per_subject: -1,
            max_bytes: -1,
            allow_direct: true,
            sources: Some(vec![stream::Source {
                name: JOBS_STREAM.to_owned(),
                subject_transforms: vec![
                    stream::SubjectTransform {
                        source: "trellis.jobs.*.*.*.created".to_owned(),
                        destination: "trellis.work.$1.$2".to_owned(),
                    },
                    stream::SubjectTransform {
                        source: "trellis.jobs.*.*.*.retried".to_owned(),
                        destination: "trellis.work.$1.$2".to_owned(),
                    },
                ],
                ..Default::default()
            }]),
            ..Default::default()
        },
    ]
}

/// The dead-letter journal keeps every open entry: its revision-one record
/// holds the only copy of the original evidence replay needs, so it has no age
/// or size limit. Settled entries are purged by the Events retention loop. A
/// replay envelope keeps `[events] dead_letter_retention_days`.
fn events_stream_configs(config: &RuntimeConfig) -> [stream::Config; 3] {
    [
        stream::Config {
            name: DLQ_STREAM.to_owned(),
            subjects: vec![DLQ_SUBJECTS.to_owned()],
            retention: stream::RetentionPolicy::Limits,
            storage: stream::StorageType::File,
            discard: stream::DiscardPolicy::New,
            max_messages: -1,
            max_messages_per_subject: -1,
            max_bytes: -1,
            allow_direct: true,
            ..Default::default()
        },
        stream::Config {
            name: REPLAY_STREAM.to_owned(),
            subjects: vec![REPLAY_SUBJECTS.to_owned()],
            retention: stream::RetentionPolicy::Limits,
            storage: stream::StorageType::File,
            discard: stream::DiscardPolicy::New,
            max_age: days(config.dead_letter_retention_days()),
            max_messages: -1,
            max_messages_per_subject: 1,
            max_bytes: -1,
            discard_new_per_subject: true,
            allow_direct: true,
            ..Default::default()
        },
        advisory_stream_config(config),
    ]
}

/// A max-deliveries advisory is useful only while the original event it names
/// is still in the event stream, so it keeps the event stream's retention.
fn advisory_stream_config(config: &RuntimeConfig) -> stream::Config {
    stream::Config {
        name: JOBS_ADVISORIES_STREAM.to_owned(),
        subjects: vec!["$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>".to_owned()],
        retention: stream::RetentionPolicy::Limits,
        storage: stream::StorageType::File,
        discard: stream::DiscardPolicy::New,
        max_age: days(config.events_history_retention_days()),
        max_messages: -1,
        max_messages_per_subject: -1,
        max_bytes: -1,
        ..Default::default()
    }
}

/// The Health stream keeps `[health] transport_retention_hours` of
/// heartbeats and transitions. An optional `transport_max_bytes` sets a size bound.
/// JetStream reserves a bound against the broker's storage whether or not the
/// stream holds anything.
fn health_stream_config(config: &RuntimeConfig) -> stream::Config {
    let health = config.health.as_ref();
    let max_age = Duration::from_secs(
        health
            .and_then(|health| health.transport_retention_hours)
            .map_or(u64::from(DEFAULT_TRANSPORT_RETENTION_HOURS), u64::from)
            * 60
            * 60,
    );
    let max_bytes = health
        .and_then(|health| health.transport_max_bytes)
        .map_or(-1, |bytes| i64::try_from(bytes).unwrap_or(i64::MAX));
    stream::Config {
        name: HEALTH_STREAM.to_owned(),
        subjects: vec![HEALTH_SUBJECT.into(), HEALTH_STATUS_SUBJECT.into()],
        retention: stream::RetentionPolicy::Limits,
        storage: stream::StorageType::File,
        discard: stream::DiscardPolicy::Old,
        max_age,
        max_bytes,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncBufReadExt as _;

    async fn start_nats(
        directory: &std::path::Path,
    ) -> (tokio::process::Child, async_nats::Client) {
        // Held until the broker's listener is up; see ReservedPort.
        let reservation = trellis_local_nats::ReservedPort::reserve().unwrap();
        let port = reservation.port();
        let binary =
            std::env::var_os("TRELLIS_NATS_SERVER_BIN").unwrap_or_else(|| "nats-server".into());
        let mut server = tokio::process::Command::new(binary)
            .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
            .arg(directory)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("producer-resolved NATS executable");
        let mut output = tokio::io::BufReader::new(server.stderr.take().unwrap()).lines();
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(line) = output.next_line().await.unwrap() {
                if line.contains("Server is ready") {
                    return;
                }
            }
            panic!("NATS exited before readiness");
        })
        .await
        .expect("NATS readiness deadline");
        let nats = async_nats::connect(format!("nats://127.0.0.1:{port}"))
            .await
            .unwrap();
        (server, nats)
    }

    async fn info(jetstream: &jetstream::Context, name: &str) -> stream::Info {
        jetstream
            .get_stream(name)
            .await
            .unwrap()
            .info()
            .await
            .unwrap()
            .clone()
    }

    #[tokio::test]
    async fn an_existing_install_takes_the_retention_policy_and_reports_its_storage() {
        let directory = tempfile::tempdir().unwrap();
        let (_server, nats) = start_nats(directory.path()).await;
        let jetstream = jetstream::new(nats.clone());
        let resources = |toml: &str| {
            ExpectedRuntimeResources::for_mode(
                RuntimeMode::All,
                &RuntimeConfig::from_toml_str(toml).unwrap(),
                stream::StorageType::File,
            )
        };

        // An installation from before retention defaults: unbounded lifecycle
        // and advisory streams that already hold data.
        let mut legacy = resources("");
        legacy.streams.retain(|stream| stream.name != AUTH_STREAM);
        for stream in &mut legacy.streams {
            if stream.name == HEALTH_STREAM {
                stream.max_age = days(1);
                stream.subjects.clear();
                stream.sources = Some(vec![stream::Source {
                    name: EVENT_STREAM.into(),
                    filter_subject: Some(LEGACY_HEARTBEAT.into()),
                    ..Default::default()
                }]);
            }
            if matches!(stream.name.as_str(), JOBS_STREAM | JOBS_ADVISORIES_STREAM) {
                stream.max_age = Duration::ZERO;
            }
        }
        legacy
            .converge_streams(nats.clone(), &crate::capacity::Shortages::default())
            .await
            .unwrap();
        jetstream
            .publish("trellis.jobs.namespace.queue.job.created", "job".into())
            .await
            .unwrap()
            .await
            .unwrap();
        for _ in 0..20 {
            jetstream
                .publish(LEGACY_HEARTBEAT, vec![b'h'; 200].into())
                .await
                .unwrap()
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while info(&jetstream, HEALTH_STREAM).await.state.messages < 20 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("health stream sources every heartbeat");

        let event = jetstream
            .publish("events.v1.orders.Paid", "retained".into())
            .await
            .unwrap()
            .await
            .unwrap();
        let policy = "[events]\nhistory_retention_days = 120\n\
                      [jobs]\nhistory_retention_days = 3\n\
                      [health]\ntransport_max_bytes = 2048\n";
        resources(policy)
            .converge_streams(nats.clone(), &crate::capacity::Shortages::default())
            .await
            .unwrap();

        let jobs = info(&jetstream, JOBS_STREAM).await;
        assert_eq!(jobs.config.max_age, days(3) + JOBS_STREAM_GRACE);
        assert_eq!(
            jobs.state.messages, 1,
            "no job is older than the new policy"
        );
        assert_eq!(
            info(&jetstream, JOBS_WORK_STREAM).await.config.max_age,
            days(3) + JOBS_STREAM_GRACE
        );
        // Extending Event retention preserves the original at its published
        // sequence and extends the horizon for retry and deduplication too.
        let retained = jetstream
            .get_stream(EVENT_STREAM)
            .await
            .unwrap()
            .get_raw_message(event.sequence)
            .await
            .unwrap();
        assert_eq!(retained.payload.as_ref(), b"retained");
        for stream in [EVENT_STREAM, JOBS_ADVISORIES_STREAM, REPLAY_STREAM] {
            assert_eq!(info(&jetstream, stream).await.config.max_age, days(120));
        }
        let dlq = info(&jetstream, DLQ_STREAM).await;
        assert_eq!(
            (dlq.config.max_age, dlq.config.max_bytes),
            (Duration::ZERO, -1),
            "the journal keeps every open dead letter"
        );
        // A smaller size policy is applied in place: the oldest heartbeats
        // go, the newest stay.
        let health = info(&jetstream, HEALTH_STREAM).await;
        assert_eq!(
            health.config.max_age,
            days(7),
            "extend the existing Health stream in place"
        );
        assert_eq!(health.config.max_bytes, 2048);
        assert!(health.state.messages > 0 && health.state.messages < 20);
        assert_eq!(health.state.last_sequence, 20);
        let fresh = jetstream
            .publish(HEALTH_SUBJECT, "fresh".into())
            .await
            .unwrap()
            .await
            .unwrap();
        assert_eq!(fresh.stream, HEALTH_STREAM);
        assert_eq!(fresh.sequence, 21);
        let opened =
            trellis_protocol::derive_event_subject("trellis.auth@v1", "Connections.Opened")
                .unwrap();
        let notice = jetstream
            .publish(opened, "opened".into())
            .await
            .unwrap()
            .await
            .unwrap();
        assert_eq!(notice.stream, AUTH_STREAM);
        assert_eq!(
            info(&jetstream, EVENT_STREAM).await.state.last_sequence,
            event.sequence
        );
        let health = info(&jetstream, HEALTH_STREAM).await;

        // The storage report reads the same streams and PostgreSQL tables.
        // Only migrate events + jobs here so `trellis_platform` is absent and
        // `authDatabase` is not reported as empty.
        let pg = trellis_local_postgres::test_harness::TestPostgres::new().await;
        trellis_events_runtime::migrate(pg.pool()).await.unwrap();
        trellis_jobs_runtime::migrate(pg.pool()).await.unwrap();
        let config = RuntimeConfig::from_toml_str(&format!(
            "[storage]\nurl = \"{url}\"\n\
            {policy}",
            url = pg.url(),
        ))
        .unwrap();
        let events = trellis_events_runtime::EventsStore::new(pg.pool().clone(), "default");
        let _jobs = trellis_jobs_runtime::JobsStore::new(pg.pool().clone(), "default");
        let class = |classes: &[crate::health::storage::StorageClass], name: &str| {
            classes
                .iter()
                .find(|class| class.name == name)
                .cloned()
                .unwrap_or_else(|| panic!("{name} is reported"))
        };
        let empty = crate::health::storage::collect(&config, &nats, pg.pool()).await;
        assert_eq!(class(&empty, "recordedEvents").records, Some(0));
        assert_eq!(class(&empty, "recordedEvents").oldest, None);
        for sequence in 1..=2 {
            events
                .insert_event(&trellis_events_runtime::ProjectedEvent {
                    stream_sequence: sequence,
                    event_id: None,
                    event_time: "2026-01-01T00:00:00Z".to_owned(),
                    subject: "events.v1.Test.Created".to_owned(),
                    owner_contract_id: None,
                    owner_event_name: None,
                    resolution: "malformed".to_owned(),
                    verification_status: "missing-proof".to_owned(),
                    publisher_kind: None,
                    publisher_deployment_id: None,
                    publisher_instance_id: None,
                    publisher_participant_id: None,
                    publisher_principal_id: None,
                    publisher_connection_id: None,
                    publisher_login_session_id: None,
                    authorization_context_digest: None,
                    trace_id: None,
                    traceparent: None,
                    payload_bytes: vec![b'p'; 1000],
                    headers_json: "{}".to_owned(),
                    projected_at: "2026-01-01T00:00:00Z".to_owned(),
                })
                .await
                .unwrap();
        }
        let classes = crate::health::storage::collect(&config, &nats, pg.pool()).await;
        let recorded = class(&classes, "recordedEvents");
        assert_eq!(recorded.records, Some(2));
        assert_eq!(class(&classes, "eventStream").retention, recorded.retention);
        assert!(recorded.bytes > 0 && recorded.bytes < 2000);
        assert_eq!(
            recorded.oldest.map(|at| at.unix_timestamp()),
            Some(1_767_225_600)
        );
        assert!(class(&classes, "eventsDatabase").bytes >= recorded.bytes);
        assert_eq!(class(&classes, "jobsDatabase").records, Some(0));
        let jobs_stream = class(&classes, "jobHistory");
        assert_eq!(jobs_stream.records, Some(1));
        assert!(jobs_stream.bytes > 0 && jobs_stream.oldest.is_some());
        assert_eq!(jobs_stream.retention, "4 days");
        assert!(
            !classes.iter().any(|class| class.name == "authDatabase"),
            "a database not on this host is not reported as empty"
        );

        // Converging again with the same policy is a no-op that keeps data.
        resources(policy)
            .converge_streams(nats, &crate::capacity::Shortages::default())
            .await
            .unwrap();
        assert_eq!(
            info(&jetstream, HEALTH_STREAM).await.state.messages,
            health.state.messages
        );
    }
}
