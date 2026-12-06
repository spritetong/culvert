// Copyright (c) 2026 Sprite Tong <spritetong@gmail.com>
// SPDX-License-Identifier: MPL-2.0
// culvert is licensed under the Mozilla Public License Version 2.0.

//! Central certificate manager coordinating file reading, watchers, and dynamic resolvers.
//! All comments and docstrings must be in English.

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rustls::RootCertStore;
use rustls::client::WebPkiServerVerifier;
use rustls::server::WebPkiClientVerifier;
use rustls::sign::CertifiedKey;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::config::model::{ClientAuthMode, ServerCertConfig};
use crate::core::error::TunnelError;

use super::events::{CertEvent, CertEventBus};
use super::reader::CertReader;
use super::resolver::{
    DynamicCertResolver, DynamicClientCertResolver, DynamicClientCertVerifier,
    DynamicServerCertVerifier,
};
use super::watcher::{DEFAULT_DEBOUNCE_INTERVAL, FileWatcher};

static GLOBAL_CERT_MANAGER: OnceLock<CertManager> = OnceLock::new();

struct CertManagerInner {
    event_bus: CertEventBus,
    watcher: FileWatcher,
}

/// Coordinates TLS certificate lifecycle, unified parsing, file watching, and dynamic reloading.
#[derive(Clone)]
pub struct CertManager {
    inner: Arc<CertManagerInner>,
}

impl CertManager {
    /// Returns the process-wide singleton `CertManager` instance.
    pub fn global() -> &'static Self {
        GLOBAL_CERT_MANAGER.get_or_init(|| Self::create_isolated(DEFAULT_DEBOUNCE_INTERVAL))
    }

    /// Returns a handle to the singleton `CertManager`.
    pub fn new() -> Self {
        Self::global().clone()
    }

    /// Creates an isolated `CertManager` instance with a custom debounce duration.
    /// Useful for isolated unit tests without sharing global singleton state.
    pub fn with_debounce_interval(debounce_interval: Duration) -> Self {
        Self::create_isolated(debounce_interval)
    }

    fn create_isolated(debounce_interval: Duration) -> Self {
        Self {
            inner: Arc::new(CertManagerInner {
                event_bus: CertEventBus::default(),
                watcher: FileWatcher::new(debounce_interval),
            }),
        }
    }

    /// Synchronizes any pending filesystem watches and triggers an immediate full reload
    /// of all registered certificates and CAs.
    pub fn refresh_all(&self) -> Result<(), TunnelError> {
        self.inner.watcher.refresh_all()
    }

    /// Stops the underlying file watcher and awaits its background task.
    pub async fn shutdown(&self) {
        self.inner.watcher.shutdown().await;
    }

    /// Returns a reference to the event bus.
    pub fn event_bus(&self) -> &CertEventBus {
        &self.inner.event_bus
    }

    /// Subscribes to certificate lifecycle events.
    pub fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<CertEvent> {
        self.inner.event_bus.subscribe()
    }

    /// Resolves or registers server certificate credentials into a `DynamicCertResolver`.
    /// - When paths are provided: loads and validates from disk, registers for watching upon `start`.
    /// - When paths are omitted: generates an ephemeral self-signed certificate (zero-config fallback).
    pub fn resolve_server_cert(
        &self,
        cert_path: Option<&str>,
        key_path: Option<&str>,
        cancel: CancellationToken,
    ) -> Result<Arc<DynamicCertResolver>, TunnelError> {
        match (cert_path, key_path) {
            (Some(cp), Some(kp)) => {
                let cert_p = PathBuf::from(cp);
                let key_p = PathBuf::from(kp);
                self.register_server_cert(cert_p, key_p, cancel)
            }
            (None, None) => {
                let certified_key = Self::generate_self_signed()?;
                Ok(Arc::new(DynamicCertResolver::new(certified_key)))
            }
            _ => Err(TunnelError::Tls(
                "Both server certificate and private key must be provided together".to_string(),
            )),
        }
    }

    /// Resolves multiple server certificates for SNI selection into a `DynamicCertResolver`.
    /// When `certs` is empty, generates an ephemeral self-signed certificate.
    pub fn resolve_server_certs(
        &self,
        certs: &[ServerCertConfig],
        strict_sni: bool,
    ) -> Result<Arc<DynamicCertResolver>, TunnelError> {
        if certs.is_empty() {
            let certified_key = Self::generate_self_signed()?;
            return Ok(Arc::new(DynamicCertResolver::new(certified_key)));
        }

        let mut slots = Vec::with_capacity(certs.len());
        let mut digests_list = Vec::with_capacity(certs.len());
        for entry in certs {
            let cert_bytes = FileWatcher::read_bytes(&entry.certificate)?;
            let key_bytes = FileWatcher::read_bytes(&entry.key)?;
            let initial_key = CertReader::parse_server_credentials(&cert_bytes, &key_bytes)?;
            digests_list.push(vec![
                FileWatcher::digest(&cert_bytes),
                FileWatcher::digest(&key_bytes),
            ]);
            slots.push((initial_key, entry.server_names.clone(), entry.default));
        }

        let resolver = Arc::new(DynamicCertResolver::new_sni(slots, strict_sni));
        for ((slot_idx, entry), digests) in certs.iter().enumerate().zip(digests_list) {
            self.watch_server_cert_slot(
                &resolver,
                slot_idx,
                entry.certificate.clone(),
                entry.key.clone(),
                digests,
            );
        }

        Ok(resolver)
    }

    /// Registers a server certificate and private key pair, validating initial credentials
    /// immediately and registering it for hot-reloading.
    pub fn register_server_cert(
        &self,
        cert_path: PathBuf,
        key_path: PathBuf,
        _cancel: CancellationToken,
    ) -> Result<Arc<DynamicCertResolver>, TunnelError> {
        let cert_bytes = FileWatcher::read_bytes(&cert_path)?;
        let key_bytes = FileWatcher::read_bytes(&key_path)?;
        let initial_key = CertReader::parse_server_credentials(&cert_bytes, &key_bytes)?;
        let digests = vec![
            FileWatcher::digest(&cert_bytes),
            FileWatcher::digest(&key_bytes),
        ];
        let resolver = Arc::new(DynamicCertResolver::new(initial_key));
        self.watch_server_cert_slot(&resolver, 0, cert_path, key_path, digests);
        Ok(resolver)
    }

    fn watch_server_cert_slot(
        &self,
        resolver: &Arc<DynamicCertResolver>,
        slot_idx: usize,
        cert_path: PathBuf,
        key_path: PathBuf,
        initial_digests: Vec<u64>,
    ) {
        let resolver_weak = Arc::downgrade(resolver);
        let event_bus = self.inner.event_bus.clone();
        let cp = cert_path.clone();
        let kp = key_path.clone();

        self.inner.watcher.register_with_digests(
            vec![cert_path, key_path],
            Some(initial_digests),
            move |files| {
            let Some(resolver) = resolver_weak.upgrade() else {
                return false;
            };
            let [c_bytes, k_bytes] = files else {
                return true;
            };
            match CertReader::parse_server_credentials(c_bytes, k_bytes) {
                Ok(new_key) => {
                    resolver.update_slot(slot_idx, new_key);
                    event_bus.emit(CertEvent::ServerCertReloaded {
                        cert_path: cp.clone(),
                        key_path: kp.clone(),
                    });
                    info!(
                        "Successfully reloaded server TLS certificates from {:?} and {:?}",
                        cp, kp
                    );
                }
                Err(err) => {
                    let err_msg = err.to_string();
                    event_bus.emit(CertEvent::ServerCertReloadFailed {
                        cert_path: cp.clone(),
                        key_path: kp.clone(),
                        error: err_msg.clone(),
                    });
                    warn!(
                        "Failed to reload server TLS certificates from {:?} / {:?}: {}; retaining currently active certificate",
                        cp, kp, err_msg
                    );
                }
            }
            true
        });
    }

    /// Registers a client CA certificate for mTLS server authentication, validating initial
    /// roots immediately and deferring filesystem watching until `CertManager::start` is called.
    pub fn register_client_ca(
        &self,
        ca_path: PathBuf,
        client_auth_mode: ClientAuthMode,
        _cancel: CancellationToken,
    ) -> Result<Arc<DynamicClientCertVerifier>, TunnelError> {
        let ca_bytes = FileWatcher::read_bytes(&ca_path)?;
        let initial_verifier = Self::build_client_verifier_from_bytes(&ca_bytes, client_auth_mode)?;
        let digests = vec![FileWatcher::digest(&ca_bytes)];
        let verifier = Arc::new(DynamicClientCertVerifier::new(initial_verifier));

        let verifier_weak = Arc::downgrade(&verifier);
        let event_bus = self.inner.event_bus.clone();
        let p = ca_path.clone();

        self.inner
            .watcher
            .register_with_digests(vec![ca_path], Some(digests), move |files| {
            let Some(verifier) = verifier_weak.upgrade() else {
                return false;
            };
            let [bytes] = files else {
                return true;
            };
            match Self::build_client_verifier_from_bytes(bytes, client_auth_mode) {
                Ok(new_verifier) => {
                    verifier.update(new_verifier);
                    event_bus.emit(CertEvent::ClientCaReloaded {
                        ca_path: p.clone(),
                    });
                    info!(
                        "Successfully reloaded client CA certificate from {:?}",
                        p
                    );
                }
                Err(err) => {
                    let err_msg = err.to_string();
                    event_bus.emit(CertEvent::ClientCaReloadFailed {
                        ca_path: p.clone(),
                        error: err_msg.clone(),
                    });
                    warn!(
                        "Failed to reload client CA certificate from {:?}: {}; retaining currently active CA trust store",
                        p, err_msg
                    );
                }
            }
            true
        });

        Ok(verifier)
    }

    /// Helper to build a `WebPkiClientVerifier` from raw CA certificate bytes.
    fn build_client_verifier_from_bytes(
        ca_bytes: &[u8],
        auth_mode: ClientAuthMode,
    ) -> Result<Arc<dyn rustls::server::danger::ClientCertVerifier>, TunnelError> {
        let roots = CertReader::parse_root_store(ca_bytes)?;
        let builder = WebPkiClientVerifier::builder(Arc::new(roots));
        let verifier = match auth_mode {
            ClientAuthMode::None => {
                return Err(TunnelError::Tls(
                    "Client CA registration called with ClientAuthMode::None".to_string(),
                ));
            }
            ClientAuthMode::Required => builder.build().map_err(|e| {
                TunnelError::Tls(format!("Failed to build client cert verifier: {}", e))
            })?,
            ClientAuthMode::Optional => builder.allow_unauthenticated().build().map_err(|e| {
                TunnelError::Tls(format!(
                    "Failed to build optional client cert verifier: {}",
                    e
                ))
            })?,
        };
        Ok(verifier)
    }

    /// Registers a client mTLS certificate and private key pair, validating initial credentials
    /// immediately and registering them for hot-reloading.
    pub fn register_client_cert(
        &self,
        cert_path: PathBuf,
        key_path: PathBuf,
    ) -> Result<Arc<DynamicClientCertResolver>, TunnelError> {
        let cert_bytes = FileWatcher::read_bytes(&cert_path)?;
        let key_bytes = FileWatcher::read_bytes(&key_path)?;
        let initial_key = CertReader::parse_server_credentials(&cert_bytes, &key_bytes)?;
        let digests = vec![
            FileWatcher::digest(&cert_bytes),
            FileWatcher::digest(&key_bytes),
        ];
        let resolver = Arc::new(DynamicClientCertResolver::new(initial_key));

        let resolver_weak = Arc::downgrade(&resolver);
        let event_bus = self.inner.event_bus.clone();
        let cp = cert_path.clone();
        let kp = key_path.clone();

        self.inner.watcher.register_with_digests(
            vec![cert_path, key_path],
            Some(digests),
            move |files| {
            let Some(resolver) = resolver_weak.upgrade() else {
                return false;
            };
            let [c_bytes, k_bytes] = files else {
                return true;
            };
            match CertReader::parse_server_credentials(c_bytes, k_bytes) {
                Ok(new_key) => {
                    resolver.update(new_key);
                    event_bus.emit(CertEvent::ClientCertReloaded {
                        cert_path: cp.clone(),
                        key_path: kp.clone(),
                    });
                    info!(
                        "Successfully reloaded client mTLS certificates from {:?} and {:?}",
                        cp, kp
                    );
                }
                Err(err) => {
                    let err_msg = err.to_string();
                    event_bus.emit(CertEvent::ClientCertReloadFailed {
                        cert_path: cp.clone(),
                        key_path: kp.clone(),
                        error: err_msg.clone(),
                    });
                    warn!(
                        "Failed to reload client mTLS certificates from {:?} / {:?}: {}; retaining currently active certificate",
                        cp, kp, err_msg
                    );
                }
            }
            true
        });

        Ok(resolver)
    }

    /// Registers a custom CA certificate used by TLS clients to verify servers,
    /// validating initial roots immediately and registering it for hot-reloading.
    pub fn register_server_ca(
        &self,
        ca_path: PathBuf,
    ) -> Result<Arc<DynamicServerCertVerifier>, TunnelError> {
        let ca_bytes = FileWatcher::read_bytes(&ca_path)?;
        let initial_verifier = Self::build_server_verifier_from_bytes(&ca_bytes)?;
        let digests = vec![FileWatcher::digest(&ca_bytes)];
        let verifier = Arc::new(DynamicServerCertVerifier::new(initial_verifier));

        let verifier_weak = Arc::downgrade(&verifier);
        let event_bus = self.inner.event_bus.clone();
        let p = ca_path.clone();

        self.inner
            .watcher
            .register_with_digests(vec![ca_path], Some(digests), move |files| {
            let Some(verifier) = verifier_weak.upgrade() else {
                return false;
            };
            let [bytes] = files else {
                return true;
            };
            match Self::build_server_verifier_from_bytes(bytes) {
                Ok(new_verifier) => {
                    verifier.update(new_verifier);
                    event_bus.emit(CertEvent::ServerCaReloaded { ca_path: p.clone() });
                    info!("Successfully reloaded server CA certificate from {:?}", p);
                }
                Err(err) => {
                    let err_msg = err.to_string();
                    event_bus.emit(CertEvent::ServerCaReloadFailed {
                        ca_path: p.clone(),
                        error: err_msg.clone(),
                    });
                    warn!(
                        "Failed to reload server CA certificate from {:?}: {}; retaining currently active CA trust store",
                        p, err_msg
                    );
                }
            }
            true
        });

        Ok(verifier)
    }

    /// Helper to build a `WebPkiServerVerifier` combining system roots with custom CA bytes.
    fn build_server_verifier_from_bytes(
        ca_bytes: &[u8],
    ) -> Result<Arc<dyn rustls::client::danger::ServerCertVerifier>, TunnelError> {
        let mut root_store = RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };
        let custom_roots = CertReader::parse_root_store(ca_bytes)?;
        for root in custom_roots.roots {
            root_store.roots.push(root);
        }
        let verifier = WebPkiServerVerifier::builder(Arc::new(root_store))
            .build()
            .map_err(|e| {
                TunnelError::Tls(format!("Failed to build server cert verifier: {}", e))
            })?;
        Ok(verifier)
    }

    /// Generates an ephemeral self-signed `CertifiedKey` for zero-configuration fallback.
    pub fn generate_self_signed() -> Result<Arc<CertifiedKey>, TunnelError> {
        let subject_alt_names = vec!["localhost".to_string(), "127.0.0.1".to_string()];
        let cert_key = rcgen::generate_simple_self_signed(subject_alt_names)
            .map_err(|e| TunnelError::Tls(format!("Failed to generate self-signed cert: {}", e)))?;

        let cert_der = cert_key.cert.der().to_vec();
        let key_der = cert_key.signing_key.serialize_der();

        let cert_chain = vec![rustls::pki_types::CertificateDer::from(cert_der)];
        let private_key = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(key_der),
        );

        let signing_key = rustls::crypto::ring::sign::any_supported_type(&private_key)
            .map_err(|e| TunnelError::Tls(format!("Failed to build signing key: {:?}", e)))?;

        let certified_key = CertifiedKey::new(cert_chain, signing_key);
        Ok(Arc::new(certified_key))
    }
}

impl Default for CertManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generate_cert_and_key() -> (String, String) {
        let cert_key = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_pem = cert_key.cert.pem();
        let key_pem = cert_key.signing_key.serialize_pem();
        (cert_pem, key_pem)
    }

    #[tokio::test]
    async fn test_cert_manager_self_signed() {
        let manager = CertManager::new();
        let cancel = CancellationToken::new();
        let resolver = manager.resolve_server_cert(None, None, cancel).unwrap();
        assert_eq!(resolver.current().cert.len(), 1);
    }

    #[tokio::test]
    async fn test_cert_manager_hot_reload_success() {
        let dir = tempfile::tempdir().unwrap();
        let (cert1, key1) = generate_cert_and_key();

        let cert_path = dir.path().join("server.crt");
        let key_path = dir.path().join("server.key");
        std::fs::write(&cert_path, &cert1).unwrap();
        std::fs::write(&key_path, &key1).unwrap();

        let manager = CertManager::with_debounce_interval(Duration::from_millis(100));
        let mut rx = manager.subscribe_events();
        let cancel = CancellationToken::new();

        let resolver = manager
            .register_server_cert(cert_path.clone(), key_path.clone(), cancel.clone())
            .unwrap();
        // Wait for deferred SyncWatches debounce to install the OS watcher
        tokio::time::sleep(Duration::from_millis(150)).await;

        let initial_der = resolver.current().cert[0].to_vec();

        // Write new cert and key
        let (cert2, key2) = generate_cert_and_key();
        std::fs::write(&cert_path, &cert2).unwrap();
        std::fs::write(&key_path, &key2).unwrap();

        // Wait for debounce and event
        let event = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(CertEvent::ServerCertReloaded { .. }) = rx.recv().await {
                    break;
                }
            }
        })
        .await;

        assert!(
            event.is_ok(),
            "Expected ServerCertReloaded event within timeout"
        );
        let updated_der = resolver.current().cert[0].to_vec();
        assert_ne!(
            initial_der, updated_der,
            "Certificate must be updated after reload"
        );

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_cert_manager_hot_reload_mismatch_preserves_old() {
        let dir = tempfile::tempdir().unwrap();
        let (cert1, key1) = generate_cert_and_key();

        let cert_path = dir.path().join("server.crt");
        let key_path = dir.path().join("server.key");
        std::fs::write(&cert_path, &cert1).unwrap();
        std::fs::write(&key_path, &key1).unwrap();

        let manager = CertManager::with_debounce_interval(Duration::from_millis(100));
        let mut rx = manager.subscribe_events();
        let cancel = CancellationToken::new();

        let resolver = manager
            .register_server_cert(cert_path.clone(), key_path.clone(), cancel.clone())
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let initial_der = resolver.current().cert[0].to_vec();

        // Write mismatched key (corrupt pairing)
        let (_, mismatched_key) = generate_cert_and_key();
        std::fs::write(&key_path, &mismatched_key).unwrap();

        // Wait for debounce and failure event
        let event = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(CertEvent::ServerCertReloadFailed { error, .. }) = rx.recv().await {
                    return error;
                }
            }
        })
        .await;

        assert!(
            event.is_ok(),
            "Expected ServerCertReloadFailed event within timeout"
        );
        let current_der = resolver.current().cert[0].to_vec();
        assert_eq!(
            initial_der, current_der,
            "Original certificate must be preserved on reload failure"
        );

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_cert_manager_hot_reload_move_replace() {
        let dir = tempfile::tempdir().unwrap();
        let (cert1, key1) = generate_cert_and_key();

        let cert_path = dir.path().join("server.crt");
        let key_path = dir.path().join("server.key");
        std::fs::write(&cert_path, &cert1).unwrap();
        std::fs::write(&key_path, &key1).unwrap();

        let manager = CertManager::with_debounce_interval(Duration::from_millis(100));
        let mut rx = manager.subscribe_events();
        let cancel = CancellationToken::new();

        let resolver = manager
            .register_server_cert(cert_path.clone(), key_path.clone(), cancel.clone())
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let initial_der = resolver.current().cert[0].to_vec();

        // Prepare new cert and key in temporary files
        let (cert2, key2) = generate_cert_and_key();
        let tmp_cert = dir.path().join("server.crt.tmp");
        let tmp_key = dir.path().join("server.key.tmp");
        std::fs::write(&tmp_cert, &cert2).unwrap();
        std::fs::write(&tmp_key, &key2).unwrap();

        // Atomic move/replace
        std::fs::rename(&tmp_cert, &cert_path).unwrap();
        std::fs::rename(&tmp_key, &key_path).unwrap();

        // Wait for debounce and event
        let event = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(CertEvent::ServerCertReloaded { .. }) = rx.recv().await {
                    break;
                }
            }
        })
        .await;

        assert!(
            event.is_ok(),
            "Expected ServerCertReloaded event after move replace within timeout"
        );
        let updated_der = resolver.current().cert[0].to_vec();
        assert_ne!(
            initial_der, updated_der,
            "Certificate must be updated after atomic move replace"
        );

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_cert_manager_hot_reload_delete_and_rename() {
        let dir = tempfile::tempdir().unwrap();
        let (cert1, key1) = generate_cert_and_key();

        let cert_path = dir.path().join("server.crt");
        let key_path = dir.path().join("server.key");
        std::fs::write(&cert_path, &cert1).unwrap();
        std::fs::write(&key_path, &key1).unwrap();

        let manager = CertManager::with_debounce_interval(Duration::from_millis(100));
        let mut rx = manager.subscribe_events();
        let cancel = CancellationToken::new();

        let resolver = manager
            .register_server_cert(cert_path.clone(), key_path.clone(), cancel.clone())
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let initial_der = resolver.current().cert[0].to_vec();

        // Prepare new cert and key in staging paths
        let (cert2, key2) = generate_cert_and_key();
        let stage_cert = dir.path().join("new_server.crt");
        let stage_key = dir.path().join("new_server.key");
        std::fs::write(&stage_cert, &cert2).unwrap();
        std::fs::write(&stage_key, &key2).unwrap();

        // Delete existing files
        std::fs::remove_file(&cert_path).unwrap();
        std::fs::remove_file(&key_path).unwrap();

        // Then rename staged files to target paths
        std::fs::rename(&stage_cert, &cert_path).unwrap();
        std::fs::rename(&stage_key, &key_path).unwrap();

        // Wait for debounce and event
        let event = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(CertEvent::ServerCertReloaded { .. }) = rx.recv().await {
                    break;
                }
            }
        })
        .await;

        assert!(
            event.is_ok(),
            "Expected ServerCertReloaded event after delete and rename within timeout"
        );
        let updated_der = resolver.current().cert[0].to_vec();
        assert_ne!(
            initial_der, updated_der,
            "Certificate must be updated after delete and rename"
        );

        manager.shutdown().await;
    }

    #[test]
    fn test_cert_manager_new_returns_singleton() {
        let a = CertManager::new();
        let b = CertManager::new();
        assert!(Arc::ptr_eq(&a.inner, &b.inner));
        assert!(Arc::ptr_eq(&a.inner, &CertManager::global().inner));
    }

    #[tokio::test]
    async fn test_cert_manager_client_cert_hot_reload() {
        let dir = tempfile::tempdir().unwrap();
        let (cert1, key1) = generate_cert_and_key();

        let cert_path = dir.path().join("client.crt");
        let key_path = dir.path().join("client.key");
        std::fs::write(&cert_path, &cert1).unwrap();
        std::fs::write(&key_path, &key1).unwrap();

        let manager = CertManager::with_debounce_interval(Duration::from_millis(100));
        let mut rx = manager.subscribe_events();

        let resolver = manager
            .register_client_cert(cert_path.clone(), key_path.clone())
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let initial_der = resolver.current().cert[0].to_vec();

        let (cert2, key2) = generate_cert_and_key();
        std::fs::write(&cert_path, &cert2).unwrap();
        std::fs::write(&key_path, &key2).unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(CertEvent::ClientCertReloaded { .. }) = rx.recv().await {
                    break;
                }
            }
        })
        .await
        .expect("Expected ClientCertReloaded after writing updated client cert");

        let updated_der = resolver.current().cert[0].to_vec();
        assert_ne!(initial_der, updated_der);

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_cert_manager_server_ca_hot_reload_after_start() {
        let dir = tempfile::tempdir().unwrap();
        let (ca1, _) = generate_cert_and_key();
        let ca_path = dir.path().join("server-ca.crt");
        std::fs::write(&ca_path, &ca1).unwrap();

        let manager = CertManager::with_debounce_interval(Duration::from_millis(100));
        let mut rx = manager.subscribe_events();

        // Register a second path after the first one is already active
        let verifier = manager.register_server_ca(ca_path.clone()).unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        let initial_ptr = Arc::as_ptr(&verifier.current()) as *const () as usize;

        let (ca2, _) = generate_cert_and_key();
        std::fs::write(&ca_path, &ca2).unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(CertEvent::ServerCaReloaded { .. }) = rx.recv().await {
                    break;
                }
            }
        })
        .await
        .expect("Expected ServerCaReloaded for dynamically registered server CA");

        let updated_ptr = Arc::as_ptr(&verifier.current()) as *const () as usize;
        assert_ne!(initial_ptr, updated_ptr);

        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_cert_manager_refresh_all_and_shutdown_restart() {
        let dir = tempfile::tempdir().unwrap();
        let (cert1, key1) = generate_cert_and_key();
        let cert_path = dir.path().join("srv.crt");
        let key_path = dir.path().join("srv.key");
        std::fs::write(&cert_path, &cert1).unwrap();
        std::fs::write(&key_path, &key1).unwrap();

        let manager = CertManager::with_debounce_interval(Duration::from_millis(200));
        let mut rx = manager.subscribe_events();
        let cancel = CancellationToken::new();

        let resolver = manager
            .register_server_cert(cert_path.clone(), key_path.clone(), cancel.clone())
            .unwrap();
        // Cancelling caller token must NOT stop the manager's internal watcher
        cancel.cancel();

        let initial_der = resolver.current().cert[0].to_vec();
        let (cert2, key2) = generate_cert_and_key();
        std::fs::write(&cert_path, &cert2).unwrap();
        std::fs::write(&key_path, &key2).unwrap();

        // Deterministic refresh_all() immediately updates and installs watches
        manager.refresh_all().unwrap();
        assert_ne!(resolver.current().cert[0].to_vec(), initial_der);
        assert!(matches!(
            rx.try_recv(),
            Ok(CertEvent::ServerCertReloaded { .. })
        ));

        // Explicit shutdown + subsequent registration must restart watcher cleanly
        manager.shutdown().await;
        let resolver2 = manager
            .register_server_cert(
                cert_path.clone(),
                key_path.clone(),
                CancellationToken::new(),
            )
            .unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;

        let der2 = resolver2.current().cert[0].to_vec();
        let (cert3, key3) = generate_cert_and_key();
        std::fs::write(&cert_path, &cert3).unwrap();
        std::fs::write(&key_path, &key3).unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(CertEvent::ServerCertReloaded { .. }) = rx.recv().await {
                    break;
                }
            }
        })
        .await
        .expect("Expected ServerCertReloaded after shutdown and restart");
        assert_ne!(resolver2.current().cert[0].to_vec(), der2);

        manager.shutdown().await;
    }
}
