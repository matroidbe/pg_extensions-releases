use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::DecodingKey;
use std::collections::HashMap;
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

struct JwksCache {
    keys: HashMap<String, jsonwebtoken::jwk::Jwk>,
    fetched_at: Instant,
}

static CACHE: RwLock<Option<JwksCache>> = RwLock::new(None);

/// When this backend last tried to fetch the key set, whatever came of it.
static LAST_FETCH: Mutex<Option<Instant>> = Mutex::new(None);

/// The shortest time between two fetches. A token naming a `kid` nobody has
/// (or a key set that cannot be fetched) costs at most one fetch per this
/// long per backend, so random kids cannot turn every request into a call to
/// the identity provider.
pub const MIN_REFETCH: Duration = Duration::from_secs(10);

/// Fetch JWKS from a URL using synchronous HTTP.
pub fn fetch_jwks(url: &str, timeout_ms: u64) -> Result<JwkSet, String> {
    let agent = ureq::Agent::config_builder()
        .timeout_global(Some(std::time::Duration::from_millis(timeout_ms)))
        .build()
        .new_agent();

    let mut response = agent
        .get(url)
        .call()
        .map_err(|e| format!("JWKS fetch failed: {e}"))?;

    let jwks: JwkSet = response
        .body_mut()
        .read_json()
        .map_err(|e| format!("JWKS parse failed: {e}"))?;

    Ok(jwks)
}

/// Update the JWKS cache with a fresh key set.
pub fn update_cache(jwks: JwkSet) {
    let mut keys_map = HashMap::new();
    for key in jwks.keys {
        if let Some(ref kid) = key.common.key_id {
            keys_map.insert(kid.clone(), key);
        }
    }

    let mut guard = CACHE.write().expect("JWKS cache lock poisoned");
    *guard = Some(JwksCache {
        keys: keys_map,
        fetched_at: Instant::now(),
    });
}

/// Parse a JWKS JSON string and update the cache.
pub fn update_cache_from_json(json: &str) -> Result<(), String> {
    let jwks: JwkSet = serde_json::from_str(json).map_err(|e| format!("JWKS parse failed: {e}"))?;
    update_cache(jwks);
    Ok(())
}

/// Resolve a decoding key by `kid`. Returns from cache if fresh, otherwise fetches.
pub fn resolve_key(kid: &str) -> Result<DecodingKey, String> {
    // Try cache first
    {
        let guard = CACHE.read().map_err(|_| "JWKS cache lock poisoned")?;
        if let Some(ref cache) = *guard {
            if let Some(jwk) = cache.keys.get(kid) {
                return DecodingKey::from_jwk(jwk)
                    .map_err(|e| format!("Failed to create decoding key: {e}"));
            }
        }
    }

    Err(format!("No key with kid={kid} in JWKS cache"))
}

/// Resolve a key, fetching from URL if not cached or if kid is unknown.
pub fn resolve_key_with_fetch(
    kid: &str,
    jwks_url: &str,
    cache_secs: u64,
    timeout_ms: u64,
) -> Result<DecodingKey, String> {
    resolve_key_or_fetch(kid, Duration::from_secs(cache_secs), || {
        fetch_jwks(jwks_url, timeout_ms)
    })
}

/// Resolve a key from the cache, fetching the key set first when the cache
/// is empty, older than `max_age`, or lacks `kid`, and no fetch was tried in
/// the last [`MIN_REFETCH`]. When a fetch fails, a key already cached is still
/// used (the identity provider being unreachable does not lock everyone out);
/// a successful fetch replaces the whole set, so a key the provider dropped
/// stops verifying at once.
pub fn resolve_key_or_fetch<F>(
    kid: &str,
    max_age: Duration,
    fetch: F,
) -> Result<DecodingKey, String>
where
    F: FnOnce() -> Result<JwkSet, String>,
{
    let (cached, fresh) = {
        let guard = CACHE.read().map_err(|_| "JWKS cache lock poisoned")?;
        match *guard {
            Some(ref cache) => (
                cache.keys.contains_key(kid),
                cache.fetched_at.elapsed() < max_age,
            ),
            None => (false, false),
        }
    };
    if cached && fresh {
        return resolve_key(kid);
    }
    let may_fetch = {
        let mut last = LAST_FETCH.lock().unwrap_or_else(|e| e.into_inner());
        let due = last.is_none_or(|t| t.elapsed() >= MIN_REFETCH);
        if due {
            *last = Some(Instant::now());
        }
        due
    };
    if may_fetch {
        match fetch() {
            Ok(jwks) => update_cache(jwks),
            Err(e) if !cached => return Err(e),
            Err(_) => {}
        }
    }
    resolve_key(kid)
}

/// Get the number of cached keys.
pub fn key_count() -> usize {
    CACHE
        .read()
        .ok()
        .and_then(|g| g.as_ref().map(|c| c.keys.len()))
        .unwrap_or(0)
}

/// Get cache status for diagnostics.
pub fn cache_status() -> (usize, Option<u64>, Option<String>) {
    let guard = CACHE.read().ok();
    match guard.as_ref().and_then(|g| g.as_ref()) {
        Some(cache) => (
            cache.keys.len(),
            Some(cache.fetched_at.elapsed().as_secs()),
            None, // URL is stored in GUC, not in cache
        ),
        None => (0, None, None),
    }
}

/// Force refresh the JWKS cache from the configured URL.
pub fn force_refresh(url: &str, timeout_ms: u64) -> Result<(), String> {
    let jwks = fetch_jwks(url, timeout_ms)?;
    update_cache(jwks);
    Ok(())
}

/// Clear the cache (for testing).
#[cfg(test)]
pub fn clear_cache() {
    let mut guard = CACHE.write().expect("JWKS cache lock poisoned");
    *guard = None;
    *LAST_FETCH.lock().unwrap_or_else(|e| e.into_inner()) = None;
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::{Mutex, MutexGuard};

    /// The key cache is process-global and the test harness runs tests on
    /// parallel threads, so one test's `clear_cache()` could empty the cache
    /// between another's update and its assertions. Every test holds this
    /// lock for its whole body — the jwt module's tests too.
    static CACHE_LOCK: Mutex<()> = Mutex::new(());

    pub(crate) fn exclusive_cache() -> MutexGuard<'static, ()> {
        let guard = CACHE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear_cache();
        guard
    }

    const TEST_JWKS_RSA: &str = r#"{
        "keys": [
            {
                "kty": "RSA",
                "kid": "test-key-1",
                "use": "sig",
                "alg": "RS256",
                "n": "0vx7agoebGcQSuuPiLJXZptN9nndrQmbXEps2aiAFbWhM78LhWx4cbbfAAtVT86zwu1RK7aPFFxuhDR1L6tSoc_BJECPebWKRXjBZCiFV4n3oknjhMstn64tZ_2W-5JsGY4Hc5n9yBXArwl93lqt7_RN5w6Cf0h4QyQ5v-65YGjQR0_FDW2QvzqY368QQMicAtaSqzs8KJZgnYb9c7d0zgdAZHzu6qMQvRL5hajrn1n91CbOpbISD08qNLyrdkt-bFTWhAI4vMQFh6WeZu0fM4lFd2NcRwr3XPksINHaQ-G_xBniIqbw0Ls1jF44-csFCur-kEgU8awapJzKnqDKgw",
                "e": "AQAB"
            }
        ]
    }"#;

    const TEST_JWKS_EC: &str = r#"{
        "keys": [
            {
                "kty": "EC",
                "kid": "ec-key-1",
                "use": "sig",
                "alg": "ES256",
                "crv": "P-256",
                "x": "f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU",
                "y": "x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0"
            }
        ]
    }"#;

    #[test]
    fn test_parse_jwks_rsa() {
        let _cache = exclusive_cache();
        update_cache_from_json(TEST_JWKS_RSA).unwrap();

        assert_eq!(key_count(), 1);

        let key = resolve_key("test-key-1");
        assert!(key.is_ok());
    }

    #[test]
    fn test_parse_jwks_ec() {
        let _cache = exclusive_cache();
        update_cache_from_json(TEST_JWKS_EC).unwrap();

        assert_eq!(key_count(), 1);

        let key = resolve_key("ec-key-1");
        assert!(key.is_ok());
    }

    #[test]
    fn test_cache_miss_returns_error() {
        let _cache = exclusive_cache();
        update_cache_from_json(TEST_JWKS_RSA).unwrap();

        let result = resolve_key("nonexistent-kid");
        assert!(result.is_err());
        let err = result.err().unwrap();
        assert!(err.contains("No key with kid=nonexistent-kid"));
    }

    #[test]
    fn test_empty_cache_returns_error() {
        let _cache = exclusive_cache();

        let result = resolve_key("any-kid");
        assert!(result.is_err());
    }

    #[test]
    fn test_cache_status_empty() {
        let _cache = exclusive_cache();
        let (count, age, _) = cache_status();
        assert_eq!(count, 0);
        assert!(age.is_none());
    }

    #[test]
    fn test_cache_status_populated() {
        let _cache = exclusive_cache();
        update_cache_from_json(TEST_JWKS_RSA).unwrap();

        let (count, age, _) = cache_status();
        assert_eq!(count, 1);
        assert!(age.is_some());
        assert!(age.unwrap() < 2); // should be near-instant
    }

    fn jwks(json: &str) -> Result<JwkSet, String> {
        serde_json::from_str(json).map_err(|e| e.to_string())
    }

    fn never() -> Result<JwkSet, String> {
        panic!("fetched although the cache had a fresh key")
    }

    #[test]
    fn test_fetch_fills_an_empty_cache() {
        let _cache = exclusive_cache();
        let key = resolve_key_or_fetch("test-key-1", Duration::from_secs(300), || {
            jwks(TEST_JWKS_RSA)
        });
        assert!(key.is_ok(), "{:?}", key.err());
        assert_eq!(key_count(), 1);
    }

    #[test]
    fn test_fresh_key_is_not_fetched_again() {
        let _cache = exclusive_cache();
        update_cache_from_json(TEST_JWKS_RSA).unwrap();
        assert!(resolve_key_or_fetch("test-key-1", Duration::from_secs(300), never).is_ok());
    }

    #[test]
    fn test_unknown_kid_fetches_once_then_waits() {
        let _cache = exclusive_cache();
        update_cache_from_json(TEST_JWKS_RSA).unwrap();
        let mut fetches = 0;
        let r = resolve_key_or_fetch("ec-key-1", Duration::from_secs(300), || {
            fetches += 1;
            jwks(TEST_JWKS_RSA)
        });
        assert!(r.is_err());
        assert_eq!(fetches, 1);
        // Within MIN_REFETCH another unknown kid does not fetch.
        let r = resolve_key_or_fetch("other-kid", Duration::from_secs(300), never);
        assert!(r.err().unwrap().contains("No key with kid=other-kid"));
    }

    #[test]
    fn test_rotated_key_is_found_by_fetching() {
        let _cache = exclusive_cache();
        update_cache_from_json(TEST_JWKS_RSA).unwrap();
        let key = resolve_key_or_fetch("ec-key-1", Duration::from_secs(300), || jwks(TEST_JWKS_EC));
        assert!(key.is_ok(), "{:?}", key.err());
        // The new set replaced the old one: the dropped key no longer verifies.
        assert!(resolve_key("test-key-1").is_err());
    }

    #[test]
    fn test_stale_key_survives_a_failed_fetch() {
        let _cache = exclusive_cache();
        update_cache_from_json(TEST_JWKS_RSA).unwrap();
        let key = resolve_key_or_fetch("test-key-1", Duration::ZERO, || Err("unreachable".into()));
        assert!(key.is_ok(), "{:?}", key.err());
    }

    #[test]
    fn test_failed_fetch_on_empty_cache_is_an_error() {
        let _cache = exclusive_cache();
        let r = resolve_key_or_fetch("test-key-1", Duration::from_secs(300), || {
            Err("unreachable".into())
        });
        assert_eq!(r.err().unwrap(), "unreachable");
    }

    #[test]
    fn test_fetches_over_http_when_the_cache_is_empty() {
        use std::io::{Read, Write};
        let _cache = exclusive_cache();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/certs", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut conn, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = conn.read(&mut buf);
            let body = TEST_JWKS_RSA;
            let _ = write!(
                conn,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
        });
        let key = resolve_key_with_fetch("test-key-1", &url, 300, 2000);
        server.join().unwrap();
        assert!(key.is_ok(), "{:?}", key.err());
    }
}
