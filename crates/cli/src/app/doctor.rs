//! `trellis doctor`: one report of an installation's state, from
//! `Auth.Runtime.Diagnostics`, with an ok, warning, or problem marker per
//! section and finding. It fails when anything is not ok, so a script or a
//! monitor can run it.

use std::io::Write as _;

use miette::IntoDiagnostic;
use owo_colors::OwoColorize;
use serde_json::Value;
use trellis_runtime_apis::types::AuthEmpty;

use super::storage::{bytes, usage};
use crate::{app::connect_authenticated_cli_client, cli::OutputFormat, output};

/// `✓`, `!`, or `✗` for `ok`, `warning`, or `problem`, colored.
fn marker(status: &str) -> String {
    match status {
        "ok" => "✓".green().to_string(),
        "warning" => "!".yellow().to_string(),
        _ => "✗".red().to_string(),
    }
}

pub(super) async fn run(format: OutputFormat) -> miette::Result<()> {
    let diagnostics = async {
        let (_state, connected) = connect_authenticated_cli_client().await?;
        trellis_runtime_apis::apps::trellis_cli::Client::from_generated(connected)
            .trellis_auth_v1()
            .runtime_diagnostics(&AuthEmpty {
                extra: Default::default(),
            })
            .await
            .into_diagnostic()
    };
    let report = match diagnostics.await {
        Ok(report) => serde_json::to_value(report).into_diagnostic()?,
        // The platform answers the report; while it stands by, sign-in and
        // the report fail, and the server's readiness answer says why.
        Err(error) => return standing_by(format, error).await,
    };
    output::emit(format, &report, |report| {
        print(report);
        Ok(())
    })?;
    let count = |status: &str| {
        [
            "server",
            "health",
            "jetstream",
            "disk",
            "certificates",
            "failures",
            "work",
        ]
        .iter()
        .flat_map(|section| output::list(&report[section], "findings"))
        .filter(|finding| finding["status"] == status)
        .count()
    };
    match report["status"].as_str() {
        Some("ok") => Ok(()),
        _ => Err(miette::miette!(
            "Trellis needs attention: {} and {}.",
            output::plural(count("problem"), "problem"),
            output::plural(count("warning"), "warning")
        )),
    }
}

/// Reports why the server does not serve the diagnostics report: its
/// `/readyz` answer names each piece of work that stands by and why, as when
/// NATS stopped expiring the runtime lease records. Without such an answer,
/// `failure`, why the report could not be had, is the error.
async fn standing_by(format: OutputFormat, failure: miette::Report) -> miette::Result<()> {
    let readiness = async {
        let selection = super::native_auth::Selection::load().ok()?;
        let mut client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .no_proxy();
        if !selection.root_certificates.is_empty() {
            let mut certificates = Vec::new();
            for root in &selection.root_certificates {
                certificates.extend(
                    reqwest::Certificate::from_pem_bundle(&std::fs::read(root).ok()?).ok()?,
                );
            }
            client = client.tls_certs_only(certificates);
        }
        let origin = selection.scope.issuer.trim_end_matches('/');
        let response = client
            .build()
            .ok()?
            .get(format!("{origin}/readyz"))
            .send()
            .await
            .ok()?;
        let answer: Value = serde_json::from_slice(&response.bytes().await.ok()?).ok()?;
        let standing_by = answer["standingBy"].as_object()?.clone();
        (!standing_by.is_empty()).then_some((origin.to_owned(), standing_by))
    };
    let Some((origin, standing_by)) = readiness.await else {
        return Err(failure);
    };
    let findings: Vec<Value> = standing_by
        .iter()
        .map(|(work, reason)| {
            serde_json::json!({
                "status": "problem",
                "message": format!("{work} is standing by: {}", reason.as_str().unwrap_or_default()),
            })
        })
        .collect();
    let report = serde_json::json!({
        "status": "problem",
        "server": { "status": "problem", "origin": origin, "findings": findings },
    });
    output::emit(format, &report, |report| {
        let mut stdout = anstream::stdout().lock();
        let _ = writeln!(stdout, "{} {}", marker("problem"), "Server".bold());
        let _ = writeln!(
            stdout,
            "    {}  {}",
            "Origin".dimmed(),
            output::field(&report["server"], "origin")
        );
        for finding in output::list(&report["server"], "findings") {
            let _ = writeln!(
                stdout,
                "  {} {}",
                marker("problem"),
                output::field(finding, "message")
            );
        }
        Ok(())
    })?;
    Err(miette::miette!(
        "Trellis is not serving, so its full report is unavailable: {failure}"
    ))
}

fn print(report: &Value) {
    let mut stdout = anstream::stdout().lock();
    write_report(&mut stdout, report);
}

fn write_report(stdout: &mut impl std::io::Write, report: &Value) {
    let mut heading = |title: &str, section: &Value, fields: &[(&str, String)]| {
        let _ = writeln!(
            stdout,
            "{} {}",
            marker(section["status"].as_str().unwrap_or_default()),
            title.bold()
        );
        let width = fields
            .iter()
            .map(|(label, _)| label.len())
            .max()
            .unwrap_or(0);
        for (label, value) in fields.iter().filter(|(_, value)| !value.is_empty()) {
            let _ = writeln!(
                stdout,
                "    {}{}  {value}",
                label.dimmed(),
                " ".repeat(width - label.len())
            );
        }
        for finding in output::list(section, "findings") {
            let _ = writeln!(
                stdout,
                "  {} {}",
                marker(finding["status"].as_str().unwrap_or_default()),
                output::field(finding, "message")
            );
        }
        let _ = writeln!(stdout);
    };

    let server = &report["server"];
    heading(
        "Server",
        server,
        &[
            ("Version", output::field(server, "version")),
            ("Installation", output::field(server, "installationId")),
            ("Mode", output::field(server, "mode")),
            (
                "Started",
                output::absolute_time(&output::field(server, "startedAt")),
            ),
        ],
    );

    let health = &report["health"];
    let deployments: Vec<(&str, String)> = output::list(health, "deployments")
        .iter()
        .map(|deployment| {
            let instances = output::list(deployment, "instances");
            let states = instances
                .iter()
                .map(|instance| output::state(&output::field(instance, "state")))
                .collect::<Vec<_>>()
                .join(", ");
            let label = deployment["title"].as_str().unwrap_or_default();
            let value = if instances.is_empty() {
                "no instances".to_owned()
            } else {
                format!("{}: {states}", output::plural(instances.len(), "instance"))
            };
            (label, value)
        })
        .collect();
    heading("Health", health, &deployments);

    let jetstream = &report["jetstream"];
    if !jetstream.is_null() {
        let count = |count: &str, max: &str| match (&jetstream[count], &jetstream[max]) {
            (Value::Null, _) => String::new(),
            (_, Value::Null) => output::field(jetstream, count),
            _ => format!(
                "{} of {}",
                output::field(jetstream, count),
                output::field(jetstream, max)
            ),
        };
        let measured = |key: &str| {
            if jetstream[key].is_null() {
                String::new()
            } else {
                usage(&jetstream[key])
            }
        };
        heading(
            "JetStream",
            jetstream,
            &[
                ("Storage", measured("storage")),
                ("Server storage", measured("serverStorage")),
                ("Memory", measured("memory")),
                ("Server memory", measured("serverMemory")),
                ("Streams", count("streams", "maxStreams")),
                ("Consumers", count("consumers", "maxConsumers")),
            ],
        );
    }

    let disk = &report["disk"];
    if !disk.is_null() {
        heading(
            "Disk",
            disk,
            &[
                ("Path", output::field(disk, "path")),
                (
                    "Free",
                    if disk["free"].is_null() {
                        String::new()
                    } else {
                        format!("{} of {}", bytes(&disk["free"]), bytes(&disk["total"]))
                    },
                ),
            ],
        );
    }

    let certificates = &report["certificates"];
    let mut fields = vec![("Transport", output::field(certificates, "transport"))];
    for certificate in output::list(certificates, "certificates") {
        let role = if certificate["role"] == "served" {
            "Served"
        } else {
            "Issuing CA"
        };
        fields.push((
            role,
            format!(
                "{}, issued by {}, expires {}",
                output::field(certificate, "subject"),
                output::field(certificate, "issuer"),
                output::absolute_time(&output::field(certificate, "notAfter"))
            ),
        ));
    }
    heading("Certificates", certificates, &fields);

    let failures = &report["failures"];
    let listed = output::list(failures, "failures");
    let mut fields = Vec::new();
    for failure in listed {
        fields.push((
            "Failure",
            [
                output::absolute_time(&output::field(failure, "at")),
                output::field(failure, "id"),
                output::field(failure, "route"),
                output::field(failure, "code"),
            ]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("  ")
                + ": "
                + &output::field(failure, "error"),
        ));
    }
    if listed.is_empty() {
        fields.push(("Failures", "none since the server started".to_owned()));
    }
    heading("Recent server failures", failures, &fields);

    let work = &report["work"];
    heading(
        "Background work",
        work,
        &[
            (
                "Stuck enforcement",
                output::list(work, "stuckEnforcement").len().to_string(),
            ),
            (
                "Set aside",
                output::list(work, "setAside").len().to_string(),
            ),
        ],
    );
}

#[cfg(test)]
mod tests {
    use super::write_report;
    use serde_json::json;
    use trellis_runtime_apis::types::AuthRuntimeDiagnosticsResponse;

    #[test]
    fn report_without_jetstream_or_disk_decodes_and_renders() {
        let raw = json!({
            "asOf": "2026-01-01T00:00:00Z",
            "status": "ok",
            "server": {
                "status": "ok",
                "findings": [],
                "version": "0.100.0",
                "installationId": "inst-1",
                "mode": "all",
                "startedAt": "2026-01-01T00:00:00Z",
                "uptimeSeconds": "10"
            },
            "health": {
                "status": "ok",
                "findings": [],
                "deployments": []
            },
            "certificates": {
                "status": "ok",
                "findings": [],
                "transport": "tls",
                "certificates": []
            },
            "failures": {
                "status": "ok",
                "findings": [],
                "failures": []
            },
            "work": {
                "status": "ok",
                "findings": [],
                "stuckEnforcement": [],
                "setAside": []
            }
        });
        let decoded: AuthRuntimeDiagnosticsResponse = serde_json::from_value(raw)
            .expect("diagnostics response decodes without optional sections");
        let serialized = serde_json::to_value(&decoded).expect("diagnostics response re-encodes");

        let mut rendered = Vec::new();
        write_report(&mut rendered, &serialized);
        let text = String::from_utf8(rendered).expect("utf8 output");
        assert!(text.contains("Server"));
        assert!(!text.contains("JetStream"));
        assert!(!text.contains("Disk"));

        let mut with_optional = serialized;
        with_optional["jetstream"] = json!({
            "status": "ok",
            "findings": [],
            "streams": "2",
            "maxStreams": "10"
        });
        with_optional["disk"] = json!({
            "status": "ok",
            "findings": [],
            "path": "/var/lib/trellis"
        });
        let mut rendered_with_optional = Vec::new();
        write_report(&mut rendered_with_optional, &with_optional);
        let text_with_optional = String::from_utf8(rendered_with_optional).expect("utf8 output");
        assert!(text_with_optional.contains("JetStream"));
        assert!(text_with_optional.contains("Disk"));
    }
}
