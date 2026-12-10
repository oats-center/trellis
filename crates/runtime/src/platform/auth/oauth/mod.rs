//! Embedded OAuth integration. The engine owns OAuth and DPoP validation;
//! Trellis adds capability policy and the signed ephemeral NATS-key binding.

pub(super) mod account;
mod assets;
mod binding;
mod cimd;
mod details;
mod device;
mod engine;
pub(super) mod enrollment;
pub(crate) mod http;
mod nonce;
pub(super) mod oidc;
mod portal;
pub(crate) mod storage;
mod theme;
mod upstream_http;

#[cfg(test)]
pub(super) mod engine_tests;
#[cfg(test)]
mod lapsed_tests;
#[cfg(test)]
mod prompt_tests;

#[cfg(test)]
pub(super) use crate::config::ListenerTransport as OAuthTransport;
pub(super) use binding::TokenBinding;
pub(super) use cimd::{ClientDocument, ClientDocuments};
pub(super) use details::RequestedAuthority;
pub(crate) use engine::OAuthEngine;
#[cfg(test)]
pub(crate) use engine::{TokenError, TrellisTokenResponse};
#[cfg(test)]
pub(crate) use http::router;
pub(super) use portal::ConsentPresentation;
#[cfg(test)]
pub(super) use portal::LocalSignUp;
pub(crate) use storage::OAuthStorage;
