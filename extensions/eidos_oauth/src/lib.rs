use pgrx::prelude::*;
use std::ffi::CString;

pub mod claims;
pub mod ffi;
pub mod jwks;
pub mod jwt;
pub mod rs256;
pub mod validator;

pgrx::pg_module_magic!();

// ── GUC Settings ────────────────────────────────────────────────────

pub(crate) static JWKS_URL: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

pub(crate) static ISSUER: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

pub(crate) static AUDIENCE: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

pub(crate) static ROLE_CLAIM: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

pub(crate) static ROLE_PREFIX: pgrx::GucSetting<Option<CString>> =
    pgrx::GucSetting::<Option<CString>>::new(None);

pub(crate) static JWKS_CACHE_SECS: pgrx::GucSetting<i32> = pgrx::GucSetting::<i32>::new(300);

pub(crate) static JWKS_TIMEOUT_MS: pgrx::GucSetting<i32> = pgrx::GucSetting::<i32>::new(5000);

// ── Initialization ──────────────────────────────────────────────────

#[pg_guard]
pub extern "C-unwind" fn _PG_init() {
    pgrx::GucRegistry::define_string_guc(
        c"eidos_oauth.jwks_url",
        c"URL to fetch JWKS for token validation",
        c"The JWKS endpoint URL (e.g., https://auth.example.com/.well-known/jwks.json)",
        &JWKS_URL,
        pgrx::GucContext::Sighup,
        pgrx::GucFlags::default(),
    );
    pgrx::GucRegistry::define_string_guc(
        c"eidos_oauth.issuer",
        c"Expected JWT issuer (iss claim)",
        c"If set, tokens with a different issuer will be rejected",
        &ISSUER,
        pgrx::GucContext::Sighup,
        pgrx::GucFlags::default(),
    );
    pgrx::GucRegistry::define_string_guc(
        c"eidos_oauth.audience",
        c"Expected JWT audience (aud claim)",
        c"If set, tokens not containing this audience will be rejected",
        &AUDIENCE,
        pgrx::GucContext::Sighup,
        pgrx::GucFlags::default(),
    );
    pgrx::GucRegistry::define_string_guc(
        c"eidos_oauth.role_claim",
        c"JWT claim to use as the authenticated identity",
        c"The claim whose value becomes the authn_id. Defaults to 'sub'.",
        &ROLE_CLAIM,
        pgrx::GucContext::Sighup,
        pgrx::GucFlags::default(),
    );
    pgrx::GucRegistry::define_string_guc(
        c"eidos_oauth.role_prefix",
        c"Prefix added to the identity extracted from JWT",
        c"E.g., 'oauth_' maps sub=admin to authn_id oauth_admin. Defaults to empty.",
        &ROLE_PREFIX,
        pgrx::GucContext::Sighup,
        pgrx::GucFlags::default(),
    );
    pgrx::GucRegistry::define_int_guc(
        c"eidos_oauth.jwks_cache_seconds",
        c"How long to cache JWKS keys (seconds)",
        c"JWKS keys are cached in memory. Set to 0 to disable caching.",
        &JWKS_CACHE_SECS,
        0,
        86400,
        pgrx::GucContext::Sighup,
        pgrx::GucFlags::default(),
    );
    pgrx::GucRegistry::define_int_guc(
        c"eidos_oauth.jwks_timeout_ms",
        c"HTTP timeout for JWKS fetch in milliseconds",
        c"Maximum time to wait for JWKS endpoint response",
        &JWKS_TIMEOUT_MS,
        100,
        30000,
        pgrx::GucContext::Sighup,
        pgrx::GucFlags::default(),
    );
}

// ── GUC Helpers ─────────────────────────────────────────────────────

/// Read a string GUC value. Returns None if not set or not valid UTF-8.
pub(crate) fn guc_str(guc: &pgrx::GucSetting<Option<CString>>) -> Option<String> {
    let val = guc.get();
    val.as_ref()
        .and_then(|c| c.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// Verify a token with the configured issuer and audience. With
/// `eidos_oauth.jwks_url` set, the key comes from this backend's cache,
/// filled from that URL when it is empty, older than
/// `eidos_oauth.jwks_cache_seconds` or lacks the token's `kid`: a pooled
/// backend (`eidos serve`) has nothing else to fill it. Without a URL, only
/// keys loaded into the cache are used.
pub(crate) fn verify_token(token: &str) -> Result<jwt::DecodedToken, String> {
    let issuer = guc_str(&ISSUER);
    let audience = guc_str(&AUDIENCE);
    match guc_str(&JWKS_URL) {
        Some(url) => {
            let cache_secs = JWKS_CACHE_SECS.get().max(0) as u64;
            let timeout_ms = JWKS_TIMEOUT_MS.get().max(0) as u64;
            jwt::decode_and_verify_with(token, issuer.as_deref(), audience.as_deref(), |kid| {
                jwks::resolve_key_with_fetch(kid, &url, cache_secs, timeout_ms)
            })
        }
        None => jwt::decode_and_verify(token, issuer.as_deref(), audience.as_deref()),
    }
}

// ── SQL Helper Functions ────────────────────────────────────────────

/// Validate a JWT token and return its claims as JSONB.
/// Useful for testing token validation without the OAuth auth flow.
#[pg_extern]
fn oauth_validate_token(token: &str) -> pgrx::JsonB {
    match verify_token(token) {
        Ok(decoded) => pgrx::JsonB(serde_json::Value::Object(decoded.claims)),
        Err(e) => pgrx::error!("Token validation failed: {}", e),
    }
}

/// Get a specific claim from a JWT token.
#[pg_extern]
fn oauth_get_claim(token: &str, claim: &str) -> Option<String> {
    match verify_token(token) {
        Ok(decoded) => decoded.claims.get(claim).map(|v| match v {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        }),
        Err(e) => pgrx::error!("Token validation failed: {}", e),
    }
}

/// Inject JWT claims into session GUCs manually.
/// Useful on PG < 18 where the validator callback isn't available,
/// or for testing GUC injection.
#[pg_extern]
fn oauth_inject_claims(token: &str) -> bool {
    match verify_token(token) {
        Ok(decoded) => {
            unsafe { claims::inject_claims_as_gucs(&decoded.claims) };
            true
        }
        Err(e) => pgrx::error!("Token validation failed: {}", e),
    }
}

/// Get the current JWKS cache status.
#[pg_extern]
fn oauth_jwks_status() -> pgrx::JsonB {
    let (key_count, age_secs, _) = jwks::cache_status();
    pgrx::JsonB(serde_json::json!({
        "cached_keys": key_count,
        "cache_age_seconds": age_secs,
    }))
}

/// Force refresh the JWKS cache from the configured URL.
#[pg_extern]
fn oauth_refresh_jwks() -> bool {
    let url = guc_str(&JWKS_URL);
    let url = match url {
        Some(u) => u,
        None => pgrx::error!("eidos_oauth.jwks_url is not configured"),
    };
    let timeout_ms = JWKS_TIMEOUT_MS.get() as u64;

    match jwks::force_refresh(&url, timeout_ms) {
        Ok(()) => true,
        Err(e) => pgrx::error!("JWKS refresh failed: {}", e),
    }
}

/// Generate an RS256 signing key: `{"private_pem": <PKCS#8 PEM>, "jwk": <public JWK>}`.
/// The JWK's `kid` is its RFC 7638 SHA-256 thumbprint. The extension keeps no
/// copy of the key; store `private_pem` somewhere only its owner can read.
#[pg_extern(volatile)]
fn jwt_rsa_generate(bits: default!(i32, 2048)) -> pgrx::JsonB {
    let bits = usize::try_from(bits).unwrap_or(0);
    match rs256::generate(bits) {
        Ok(g) => pgrx::JsonB(serde_json::json!({
            "private_pem": g.private_pem,
            "jwk": g.jwk,
        })),
        Err(e) => pgrx::error!("jwt_rsa_generate: {}", e),
    }
}

/// Sign `claims` as a compact RS256 JWS with header
/// `{"alg":"RS256","typ":"JWT","kid":<kid>}`.
#[pg_extern(immutable, parallel_safe)]
fn jwt_sign_rs256(private_pem: &str, kid: &str, claims: pgrx::JsonB) -> String {
    match rs256::sign(private_pem, kid, &claims.0) {
        Ok(token) => token,
        Err(e) => pgrx::error!("jwt_sign_rs256: {}", e),
    }
}

/// True only if `token`'s header alg is RS256 and its signature verifies
/// against the RSA public key in `jwk`. Signature only: no exp/iss/aud checks.
/// Malformed input returns false rather than raising.
#[pg_extern(immutable, parallel_safe)]
fn jwt_verify_rs256(jwk: pgrx::JsonB, token: &str) -> bool {
    rs256::verify(&jwk.0, token)
}

/// Return extension documentation.
#[pg_extern]
fn oauth_docs() -> &'static str {
    include_str!("../README.md")
}

// ── Test Setup ──────────────────────────────────────────────────────

#[cfg(test)]
pub mod pg_test {
    pub fn setup(_options: Vec<&str>) {
        // noop — required by #[pg_test] macro
    }

    pub fn postgresql_conf_options() -> Vec<&'static str> {
        vec![]
    }
}

// ── Tests ───────────────────────────────────────────────────────────

#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod tests {
    use pgrx::prelude::*;

    #[pg_test]
    fn test_oauth_jwks_status_returns_json() {
        let result = Spi::get_one::<pgrx::JsonB>("SELECT eidos_oauth.oauth_jwks_status()");
        assert!(result.is_ok());
        let json = result.unwrap().unwrap();
        let obj = json.0.as_object().unwrap();
        assert!(obj.contains_key("cached_keys"));
        assert!(obj.contains_key("cache_age_seconds"));
    }

    fn generate() -> serde_json::Value {
        Spi::get_one::<pgrx::JsonB>("SELECT eidos_oauth.jwt_rsa_generate()")
            .unwrap()
            .unwrap()
            .0
    }

    fn sign(key: &serde_json::Value, claims: &str) -> String {
        Spi::get_one_with_args::<String>(
            "SELECT eidos_oauth.jwt_sign_rs256($1, $2, $3::jsonb)",
            &[
                key["private_pem"].as_str().unwrap().into(),
                key["jwk"]["kid"].as_str().unwrap().into(),
                claims.into(),
            ],
        )
        .unwrap()
        .unwrap()
    }

    fn verify(jwk: &serde_json::Value, token: &str) -> bool {
        Spi::get_one_with_args::<bool>(
            "SELECT eidos_oauth.jwt_verify_rs256($1, $2)",
            &[pgrx::JsonB(jwk.clone()).into(), token.into()],
        )
        .unwrap()
        .unwrap()
    }

    #[pg_test]
    fn test_jwt_rs256_round_trip_in_sql() {
        let key = generate();
        assert!(key["private_pem"]
            .as_str()
            .unwrap()
            .starts_with("-----BEGIN PRIVATE KEY-----"));
        let kid = key["jwk"]["kid"].as_str().unwrap();
        assert_eq!(
            kid,
            crate::rs256::thumbprint(
                key["jwk"]["n"].as_str().unwrap(),
                key["jwk"]["e"].as_str().unwrap()
            )
        );
        let token = sign(&key, r#"{"sub": "alice", "n": 1}"#);
        assert!(verify(&key["jwk"], &token));

        let other = generate();
        assert!(!verify(&other["jwk"], &token));
        assert!(!verify(&key["jwk"], "garbage"));
        assert!(!verify(&serde_json::json!({"kty": "RSA"}), &token));
    }

    #[pg_test]
    fn test_jwt_sign_and_verify_in_one_statement() {
        let ok = Spi::get_one::<bool>(
            "WITH k AS (SELECT eidos_oauth.jwt_rsa_generate(2048) AS k) \
             SELECT eidos_oauth.jwt_verify_rs256(k->'jwk', \
                    eidos_oauth.jwt_sign_rs256(k->>'private_pem', k->'jwk'->>'kid', \
                                               '{\"sub\":\"bob\"}')) FROM k",
        )
        .unwrap()
        .unwrap();
        assert!(ok);
    }

    #[pg_test]
    #[should_panic(expected = "between 2048 and 4096")]
    fn test_jwt_rsa_generate_refuses_1024_bits() {
        let _ = Spi::get_one::<pgrx::JsonB>("SELECT eidos_oauth.jwt_rsa_generate(1024)");
    }

    #[pg_test]
    #[should_panic(expected = "invalid RSA private key")]
    fn test_jwt_sign_rs256_refuses_a_bad_key() {
        let _ =
            Spi::get_one::<String>("SELECT eidos_oauth.jwt_sign_rs256('nope', 'k', '{}'::jsonb)");
    }

    #[pg_test]
    fn test_jwt_functions_volatility_and_strictness() {
        let rows = Spi::get_one::<String>(
            "SELECT string_agg(proname || ':' || provolatile::text || ':' || proisstrict::text || ':' || proparallel::text, ',' ORDER BY proname) \
             FROM pg_proc WHERE pronamespace = 'eidos_oauth'::regnamespace AND proname LIKE 'jwt\\_%'",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            rows,
            "jwt_rsa_generate:v:true:u,jwt_sign_rs256:i:true:s,jwt_verify_rs256:i:true:s"
        );
    }
}
