// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Dynamic certificate resolver and client certificate verifier for runtime hot-reloading.
//! All comments and docstrings must be in English.

use std::sync::Arc;

use ahash::AHashMap;
use parking_lot::RwLock;
use rustls::client::ResolvesClientCert;
use rustls::client::danger::{ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme};

use super::reader::CertReader;

struct CertSlot {
    key: Arc<CertifiedKey>,
    explicit_names: Option<Vec<String>>,
    is_default: bool,
}

struct CertRoutingTable {
    slots: Vec<CertSlot>,
    exact: AHashMap<String, usize>,
    wildcards: Vec<(String, usize)>,
    default_idx: Option<usize>,
    strict_sni: bool,
}

impl CertRoutingTable {
    fn from_slots(slots: Vec<CertSlot>, strict_sni: bool) -> Self {
        let mut table = Self {
            slots,
            exact: AHashMap::new(),
            wildcards: Vec::new(),
            default_idx: None,
            strict_sni,
        };
        table.rebuild_index();
        table
    }

    fn rebuild_index(&mut self) {
        self.exact.clear();
        self.wildcards.clear();
        let mut explicit_default = None;

        for (idx, slot) in self.slots.iter().enumerate() {
            if slot.is_default && explicit_default.is_none() {
                explicit_default = Some(idx);
            }
            let names = match &slot.explicit_names {
                Some(explicit) => explicit.clone(),
                None => slot
                    .key
                    .cert
                    .first()
                    .map(CertReader::extract_san_names)
                    .unwrap_or_default(),
            };
            for raw in names {
                let name = raw.trim().to_ascii_lowercase();
                if let Some(suffix) = name.strip_prefix("*.") {
                    if !suffix.is_empty() {
                        let dot_suffix = format!(".{suffix}");
                        if !self.wildcards.iter().any(|(w, _)| w == &dot_suffix) {
                            self.wildcards.push((dot_suffix, idx));
                        }
                    }
                } else if !name.is_empty() {
                    self.exact.entry(name).or_insert(idx);
                }
            }
        }

        self.default_idx = if self.strict_sni {
            None
        } else {
            explicit_default.or_else(|| (!self.slots.is_empty()).then_some(0))
        };
    }

    fn resolve_name(&self, server_name: Option<&str>) -> Option<Arc<CertifiedKey>> {
        if let Some(raw) = server_name {
            let sni = raw.to_ascii_lowercase();
            if let Some(&idx) = self.exact.get(&sni) {
                return self.slots.get(idx).map(|s| Arc::clone(&s.key));
            }
            for (dot_suffix, idx) in &self.wildcards {
                if sni.len() > dot_suffix.len()
                    && sni.ends_with(dot_suffix.as_str())
                    && !sni[..sni.len() - dot_suffix.len()].contains('.')
                {
                    return self.slots.get(*idx).map(|s| Arc::clone(&s.key));
                }
            }
        }
        self.default_idx
            .and_then(|idx| self.slots.get(idx))
            .map(|s| Arc::clone(&s.key))
    }
}

/// Dynamic certificate resolver implementing `rustls::server::ResolvesServerCert`.
/// Supports SNI-based multi-certificate selection and zero-downtime atomic hot-reloading.
pub struct DynamicCertResolver {
    table: RwLock<CertRoutingTable>,
}

impl DynamicCertResolver {
    /// Creates a single-certificate dynamic resolver with an initial `CertifiedKey`.
    pub fn new(initial: Arc<CertifiedKey>) -> Self {
        Self::new_sni(vec![(initial, None, true)], false)
    }

    /// Creates a multi-certificate SNI-aware dynamic resolver.
    /// Each entry is `(key, optional_explicit_server_names, is_default)`.
    pub fn new_sni(
        entries: Vec<(Arc<CertifiedKey>, Option<Vec<String>>, bool)>,
        strict_sni: bool,
    ) -> Self {
        let slots = entries
            .into_iter()
            .map(|(key, explicit_names, is_default)| CertSlot {
                key,
                explicit_names,
                is_default,
            })
            .collect();
        Self {
            table: RwLock::new(CertRoutingTable::from_slots(slots, strict_sni)),
        }
    }

    /// Atomically updates the primary (slot 0) certificate key pair.
    pub fn update(&self, new_key: Arc<CertifiedKey>) {
        self.update_slot(0, new_key);
    }

    /// Atomically updates the certificate key pair at `slot_idx` and refreshes SNI routes.
    pub fn update_slot(&self, slot_idx: usize, new_key: Arc<CertifiedKey>) {
        let mut guard = self.table.write();
        if let Some(slot) = guard.slots.get_mut(slot_idx) {
            slot.key = new_key;
            guard.rebuild_index();
        }
    }

    /// Returns a clone of the primary (or default) `CertifiedKey`.
    pub fn current(&self) -> Arc<CertifiedKey> {
        let guard = self.table.read();
        let idx = guard.default_idx.unwrap_or(0);
        guard.slots[idx].key.clone()
    }
}

impl std::fmt::Debug for DynamicCertResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicCertResolver").finish()
    }
}

impl ResolvesServerCert for DynamicCertResolver {
    fn resolve(&self, client_hello: ClientHello) -> Option<Arc<CertifiedKey>> {
        self.table.read().resolve_name(client_hello.server_name())
    }
}

/// Dynamic client certificate verifier delegating to an inner `ClientCertVerifier`.
/// Allows hot-reloading client CA trust roots without restarting listeners.
pub struct DynamicClientCertVerifier {
    inner: RwLock<Arc<dyn ClientCertVerifier>>,
}

impl DynamicClientCertVerifier {
    /// Creates a new dynamic verifier with an initial verifier.
    pub fn new(initial: Arc<dyn ClientCertVerifier>) -> Self {
        Self {
            inner: RwLock::new(initial),
        }
    }

    /// Atomically updates the active client certificate verifier.
    pub fn update(&self, new_verifier: Arc<dyn ClientCertVerifier>) {
        *self.inner.write() = new_verifier;
    }

    /// Returns a clone of the currently active verifier.
    pub fn current(&self) -> Arc<dyn ClientCertVerifier> {
        self.inner.read().clone()
    }
}

impl std::fmt::Debug for DynamicClientCertVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicClientCertVerifier").finish()
    }
}

impl ClientCertVerifier for DynamicClientCertVerifier {
    fn offer_client_auth(&self) -> bool {
        self.current().offer_client_auth()
    }

    fn client_auth_mandatory(&self) -> bool {
        // Must delegate: the trait default derives this from `offer_client_auth()`
        // and would force `ClientAuthMode::Optional` into mandatory mTLS.
        self.current().client_auth_mandatory()
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        // An empty CA hint list is valid: rustls clients still present their
        // configured client certificate. The hot-swappable inner verifier lives
        // behind a read guard, so a borrow into it cannot be returned here.
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.current()
            .verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.current().verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.current().verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.current().supported_verify_schemes()
    }
}

/// Dynamic client certificate resolver implementing `rustls::client::ResolvesClientCert`.
/// Allows zero-downtime atomic updates of active client mTLS certificates during runtime.
pub struct DynamicClientCertResolver {
    current: RwLock<Arc<CertifiedKey>>,
}

impl DynamicClientCertResolver {
    /// Creates a new dynamic client cert resolver with an initial `CertifiedKey`.
    pub fn new(initial: Arc<CertifiedKey>) -> Self {
        Self {
            current: RwLock::new(initial),
        }
    }

    /// Atomically updates the active client certificate key pair.
    pub fn update(&self, new_key: Arc<CertifiedKey>) {
        *self.current.write() = new_key;
    }

    /// Returns a clone of the currently active `CertifiedKey`.
    pub fn current(&self) -> Arc<CertifiedKey> {
        self.current.read().clone()
    }
}

impl std::fmt::Debug for DynamicClientCertResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicClientCertResolver").finish()
    }
}

impl ResolvesClientCert for DynamicClientCertResolver {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        sigschemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        let key = self.current();
        key.key.choose_scheme(sigschemes).map(|_| key)
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// Dynamic server certificate verifier delegating to an inner `ServerCertVerifier`.
/// Allows hot-reloading custom CA trust roots used by TLS clients without restarting tunnels.
pub struct DynamicServerCertVerifier {
    inner: RwLock<Arc<dyn ServerCertVerifier>>,
}

impl DynamicServerCertVerifier {
    /// Creates a new dynamic server verifier with an initial verifier.
    pub fn new(initial: Arc<dyn ServerCertVerifier>) -> Self {
        Self {
            inner: RwLock::new(initial),
        }
    }

    /// Atomically updates the active server certificate verifier.
    pub fn update(&self, new_verifier: Arc<dyn ServerCertVerifier>) {
        *self.inner.write() = new_verifier;
    }

    /// Returns a clone of the currently active verifier.
    pub fn current(&self) -> Arc<dyn ServerCertVerifier> {
        self.inner.read().clone()
    }
}

impl std::fmt::Debug for DynamicServerCertVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicServerCertVerifier").finish()
    }
}

impl ServerCertVerifier for DynamicServerCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.current().verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.current().verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.current().verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.current().supported_verify_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cert::CertManager;
    use crate::config::model::ClientAuthMode;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn test_dynamic_resolver_quic_compatibility() {
        let key = CertManager::generate_self_signed().unwrap();
        let resolver = Arc::new(DynamicCertResolver::new(key));

        let server_config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_cert_resolver(resolver.clone());

        let quic_crypto = quinn::crypto::rustls::QuicServerConfig::try_from(server_config);
        assert!(
            quic_crypto.is_ok(),
            "QuicServerConfig must support ResolvesServerCert"
        );

        // Verify resolver update works
        let new_key = CertManager::generate_self_signed().unwrap();
        resolver.update(new_key.clone());
        assert_eq!(resolver.current().cert, new_key.cert);
    }

    #[test]
    fn test_dynamic_client_verifier_preserves_auth_mode() {
        let dir = tempfile::tempdir().unwrap();
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let ca = rcgen::CertifiedIssuer::self_signed(rcgen::CertificateParams::default(), &ca_key)
            .unwrap();
        let ca_path = dir.path().join("ca.crt");
        std::fs::write(&ca_path, ca.as_ref().pem()).unwrap();

        let manager = CertManager::new();
        let optional = manager
            .register_client_ca(
                ca_path.clone(),
                ClientAuthMode::Optional,
                CancellationToken::new(),
            )
            .unwrap();
        let required = manager
            .register_client_ca(ca_path, ClientAuthMode::Required, CancellationToken::new())
            .unwrap();

        assert!(optional.offer_client_auth());
        assert!(
            !optional.client_auth_mandatory(),
            "Optional must not require a client cert"
        );
        assert!(required.offer_client_auth());
        assert!(
            required.client_auth_mandatory(),
            "Required must require a client cert"
        );
    }

    fn make_key_with_sans(sans: &[&str]) -> Arc<CertifiedKey> {
        let names: Vec<String> = sans.iter().map(|s| (*s).to_string()).collect();
        let ck = rcgen::generate_simple_self_signed(names).unwrap();
        let cert_der = rustls::pki_types::CertificateDer::from(ck.cert.der().to_vec());
        let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(ck.signing_key.serialize_der()),
        );
        let signing_key = rustls::crypto::ring::sign::any_supported_type(&key_der).unwrap();
        Arc::new(CertifiedKey::new(vec![cert_der], signing_key))
    }

    #[test]
    fn test_sni_routing_san_wildcard_default_and_strict() {
        let key_a = make_key_with_sans(&["alpha.example.com"]);
        let key_b = make_key_with_sans(&["*.beta.example.com"]);
        let key_c = make_key_with_sans(&["gamma.example.com"]);

        // Non-strict with explicit default on slot 1 (key_b)
        let resolver = DynamicCertResolver::new_sni(
            vec![
                (Arc::clone(&key_a), None, false),
                (Arc::clone(&key_b), None, true),
                (
                    Arc::clone(&key_c),
                    Some(vec!["override.custom.io".to_string()]),
                    false,
                ),
            ],
            false,
        );

        let table = resolver.table.read();
        // Exact match (case-insensitive)
        assert_eq!(
            table.resolve_name(Some("ALPHA.example.com")).unwrap().cert,
            key_a.cert
        );
        // Wildcard single-label match
        assert_eq!(
            table
                .resolve_name(Some("api.beta.example.com"))
                .unwrap()
                .cert,
            key_b.cert
        );
        // Explicit server_names override
        assert_eq!(
            table.resolve_name(Some("override.custom.io")).unwrap().cert,
            key_c.cert
        );
        // Multi-label does not match *.beta.example.com; falls back to default (key_b)
        assert_eq!(
            table
                .resolve_name(Some("deep.sub.beta.example.com"))
                .unwrap()
                .cert,
            key_b.cert
        );
        // No SNI falls back to default (key_b)
        assert_eq!(table.resolve_name(None).unwrap().cert, key_b.cert);
        drop(table);

        // Hot-reload slot 0 with a new SAN
        let key_a2 = make_key_with_sans(&["delta.example.com"]);
        resolver.update_slot(0, Arc::clone(&key_a2));
        let table = resolver.table.read();
        assert_eq!(
            table.resolve_name(Some("delta.example.com")).unwrap().cert,
            key_a2.cert
        );
        // Strict SNI mode rejects unknown and empty SNI
        let strict = DynamicCertResolver::new_sni(vec![(Arc::clone(&key_a), None, true)], true);
        let strict_table = strict.table.read();
        assert!(strict_table.resolve_name(Some("unknown.host")).is_none());
        assert!(strict_table.resolve_name(None).is_none());
    }
}
