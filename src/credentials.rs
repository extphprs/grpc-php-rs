use ext_php_rs::prelude::*;
use ext_php_rs::types::Zval;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tonic::transport::ClientTlsConfig;

static DEFAULT_ROOTS_PEM: Mutex<Option<String>> = Mutex::new(None);

/// SHA-256 fingerprint of resolved TLS credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct SslFingerprint([u8; 32]);

fn update_opt_str(hasher: &mut Sha256, opt: Option<&str>) {
    match opt {
        None => hasher.update([0u8]),
        Some(s) => {
            hasher.update([1u8]);
            hasher.update((s.len() as u64).to_le_bytes());
            hasher.update(s.as_bytes());
        }
    }
}

pub(crate) fn ssl_fingerprint(
    roots: Option<&str>,
    identity: Option<(&str, &str)>,
) -> SslFingerprint {
    let mut hasher = Sha256::new();
    hasher.update(b"grpc-php-rs:ssl-creds:v1");
    update_opt_str(&mut hasher, roots);
    match identity {
        None => hasher.update([0u8]),
        Some((cert_chain, private_key)) => {
            hasher.update([1u8]);
            update_opt_str(&mut hasher, Some(cert_chain));
            update_opt_str(&mut hasher, Some(private_key));
        }
    }
    SslFingerprint(hasher.finalize().into())
}

/// Internal representation of TLS configuration.
#[derive(Debug, Clone)]
pub enum CredentialsInner {
    Ssl {
        tls_config: ClientTlsConfig,
        fingerprint: SslFingerprint,
    },
    Composite {
        tls_config: ClientTlsConfig,
        call_plugin: Arc<Mutex<Option<Zval>>>,
    },
}

#[php_class]
#[php(name = "Grpc\\ChannelCredentials")]
pub struct GrpcChannelCredentials {
    pub(crate) inner: CredentialsInner,
}

fn build_ssl_credentials(
    pem_root_certs: Option<String>,
    pem_private_key: Option<String>,
    pem_cert_chain: Option<String>,
) -> GrpcChannelCredentials {
    // Always enable webpki-roots (Mozilla CA bundle) as fallback.
    // tonic does NOT auto-enable it even with the `tls-webpki-roots` feature.
    let mut tls = ClientTlsConfig::new().with_webpki_roots();

    let roots = pem_root_certs.or_else(|| DEFAULT_ROOTS_PEM.lock().clone());

    let identity = match (pem_cert_chain, pem_private_key) {
        (Some(cert_chain), Some(private_key)) => Some((cert_chain, private_key)),
        _ => None,
    };

    let fingerprint = ssl_fingerprint(
        roots.as_deref(),
        identity.as_ref().map(|(c, k)| (c.as_str(), k.as_str())),
    );

    if let Some(pem) = roots {
        let cert = tonic::transport::Certificate::from_pem(pem);
        tls = tls.ca_certificate(cert);
    }

    if let Some((cert_chain, private_key)) = identity {
        let id = tonic::transport::Identity::from_pem(cert_chain, private_key);
        tls = tls.identity(id);
    }

    GrpcChannelCredentials {
        inner: CredentialsInner::Ssl {
            tls_config: tls,
            fingerprint,
        },
    }
}

#[php_impl]
impl GrpcChannelCredentials {
    #[php(name = "createSsl")]
    pub fn create_ssl(
        pem_root_certs: Option<&Zval>,
        pem_private_key: Option<&Zval>,
        pem_cert_chain: Option<&Zval>,
    ) -> PhpResult<Self> {
        let msg = "createSsl expects 3 optional strings";
        let parse = |arg: Option<&Zval>| match arg {
            None => Ok(None),
            Some(zv) => {
                crate::args::nullable_string(zv).ok_or_else(|| crate::error::invalid_argument(msg))
            }
        };
        let pem_root_certs = parse(pem_root_certs)?;
        let pem_private_key = parse(pem_private_key)?;
        let pem_cert_chain = parse(pem_cert_chain)?;

        Ok(build_ssl_credentials(
            pem_root_certs,
            pem_private_key,
            pem_cert_chain,
        ))
    }

    /// Creates insecure credentials.
    ///
    /// MUST return PHP null for drop-in compatibility.
    /// The Channel constructor checks `credentials === null` to mean insecure.
    #[php(name = "createInsecure")]
    pub fn create_insecure() -> Option<Self> {
        None
    }

    #[php(name = "createComposite")]
    pub fn create_composite(channel_creds: &Zval, call_creds: &Zval) -> PhpResult<Self> {
        let channel_creds = channel_creds
            .extract::<&GrpcChannelCredentials>()
            .ok_or_else(|| {
                crate::error::invalid_argument("createComposite expects 2 Credentials")
            })?;
        let call_creds = call_creds
            .extract::<&GrpcCallCredentials>()
            .ok_or_else(|| {
                crate::error::invalid_argument("createComposite expects 2 Credentials")
            })?;

        let tls_config = match &channel_creds.inner {
            CredentialsInner::Ssl { tls_config, .. } => tls_config.clone(),
            CredentialsInner::Composite { tls_config, .. } => tls_config.clone(),
        };

        Ok(Self {
            inner: CredentialsInner::Composite {
                tls_config,
                call_plugin: Arc::clone(&call_creds.plugin),
            },
        })
    }

    /// Creates default SSL credentials (system root CAs or custom default PEM).
    #[php(name = "createDefault")]
    pub fn create_default() -> Self {
        build_ssl_credentials(None, None, None)
    }

    #[php(name = "setDefaultRootsPem")]
    pub fn set_default_roots_pem(pem: &Zval) -> PhpResult<()> {
        let pem = crate::args::string(pem)
            .ok_or_else(|| crate::error::invalid_argument("setDefaultRootsPem expects 1 string"))?;
        let mut guard = DEFAULT_ROOTS_PEM.lock();
        *guard = Some(pem);
        Ok(())
    }

    /// Checks if default root PEM has been set.
    #[php(name = "isDefaultRootsPemSet")]
    pub fn is_default_roots_pem_set() -> bool {
        let guard = DEFAULT_ROOTS_PEM.lock();
        guard.is_some()
    }

    /// Invalidates the default root PEM.
    #[php(name = "invalidateDefaultRootsPem")]
    pub fn invalidate_default_roots_pem() {
        let mut guard = DEFAULT_ROOTS_PEM.lock();
        *guard = None;
    }
}

// ---------------------------------------------------------------------------
// CallCredentials
// ---------------------------------------------------------------------------

#[php_class]
#[php(name = "Grpc\\CallCredentials")]
pub struct GrpcCallCredentials {
    pub(crate) plugin: Arc<Mutex<Option<Zval>>>,
}

#[php_impl]
impl GrpcCallCredentials {
    #[php(name = "createFromPlugin")]
    pub fn create_from_plugin(callback: &Zval) -> PhpResult<Self> {
        if !callback.is_callable() {
            return Err(crate::error::invalid_argument(
                "createFromPlugin expects 1 callback",
            ));
        }

        // Zval is !Send, but Arc is needed for shared ownership across PHP objects.
        // The callable is ONLY invoked on the PHP thread (before block_on).
        #[allow(clippy::arc_with_non_send_sync)]
        Ok(Self {
            plugin: Arc::new(Mutex::new(Some(callback.shallow_clone()))),
        })
    }

    #[php(name = "createComposite")]
    pub fn create_composite(creds1: &Zval, creds2: &Zval) -> PhpResult<Self> {
        let creds1 = creds1.extract::<&GrpcCallCredentials>().ok_or_else(|| {
            crate::error::invalid_argument("createComposite expects 2 CallCredentials")
        })?;
        let creds2 = creds2.extract::<&GrpcCallCredentials>().ok_or_else(|| {
            crate::error::invalid_argument("createComposite expects 2 CallCredentials")
        })?;

        let plugin = {
            let guard = creds1.plugin.lock();
            guard.as_ref().map(|z| z.shallow_clone())
        };

        let plugin = plugin.or_else(|| {
            let guard = creds2.plugin.lock();
            guard.as_ref().map(|z| z.shallow_clone())
        });

        #[allow(clippy::arc_with_non_send_sync)]
        Ok(Self {
            plugin: Arc::new(Mutex::new(plugin)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extract_fp(creds: &GrpcChannelCredentials) -> Option<SslFingerprint> {
        match &creds.inner {
            CredentialsInner::Ssl { fingerprint, .. } => Some(*fingerprint),
            CredentialsInner::Composite { .. } => None,
        }
    }

    #[test]
    fn ssl_fingerprint_is_deterministic_for_identical_inputs() {
        assert_eq!(ssl_fingerprint(None, None), ssl_fingerprint(None, None));
        assert_eq!(
            ssl_fingerprint(Some("ca-pem"), Some(("cert", "key"))),
            ssl_fingerprint(Some("ca-pem"), Some(("cert", "key"))),
        );
    }

    #[test]
    fn ssl_fingerprint_distinguishes_roots_variants() {
        let default = ssl_fingerprint(None, None);
        let empty = ssl_fingerprint(Some(""), None);
        let ca1 = ssl_fingerprint(Some("ca-1"), None);
        let ca2 = ssl_fingerprint(Some("ca-2"), None);

        assert_ne!(default, empty);
        assert_ne!(default, ca1);
        assert_ne!(empty, ca1);
        assert_ne!(ca1, ca2);
    }

    #[test]
    fn ssl_fingerprint_distinguishes_identity_and_avoids_concatenation_collisions() {
        let no_id = ssl_fingerprint(Some("ca"), None);
        let with_id = ssl_fingerprint(Some("ca"), Some(("cert", "key")));
        let swapped = ssl_fingerprint(Some("ca"), Some(("key", "cert")));
        let split_a = ssl_fingerprint(Some("ca"), Some(("ab", "c")));
        let split_b = ssl_fingerprint(Some("ca"), Some(("a", "bc")));
        let cross_a = ssl_fingerprint(Some("a"), Some(("bc", "d")));
        let cross_b = ssl_fingerprint(Some("ab"), Some(("c", "d")));

        assert_ne!(no_id, with_id);
        assert_ne!(with_id, swapped);
        assert_ne!(split_a, split_b);
        assert_ne!(cross_a, cross_b);
    }

    #[test]
    fn build_ssl_credentials_tracks_default_roots_and_matches_create_default() {
        *DEFAULT_ROOTS_PEM.lock() = None;

        let ssl_default = build_ssl_credentials(None, None, None);
        let create_default = GrpcChannelCredentials::create_default();
        assert_eq!(extract_fp(&ssl_default), extract_fp(&create_default));

        let ca = "-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----";
        let ssl_explicit = build_ssl_credentials(Some(ca.to_string()), None, None);
        assert_ne!(extract_fp(&ssl_default), extract_fp(&ssl_explicit));

        *DEFAULT_ROOTS_PEM.lock() = Some(ca.to_string());
        let ssl_with_global = build_ssl_credentials(None, None, None);
        let default_with_global = GrpcChannelCredentials::create_default();
        assert_eq!(extract_fp(&ssl_with_global), extract_fp(&ssl_explicit));
        assert_eq!(extract_fp(&default_with_global), extract_fp(&ssl_explicit));

        let key_only = build_ssl_credentials(Some(ca.to_string()), Some("k".to_string()), None);
        let cert_only = build_ssl_credentials(Some(ca.to_string()), None, Some("c".to_string()));
        let full_id = build_ssl_credentials(
            Some(ca.to_string()),
            Some("k".to_string()),
            Some("c".to_string()),
        );
        assert_eq!(extract_fp(&key_only), extract_fp(&ssl_explicit));
        assert_eq!(extract_fp(&cert_only), extract_fp(&ssl_explicit));
        assert_ne!(extract_fp(&full_id), extract_fp(&ssl_explicit));

        *DEFAULT_ROOTS_PEM.lock() = None;
    }
}
