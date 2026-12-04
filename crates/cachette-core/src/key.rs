//! Content hashes, cache keys, and repository-relative path safety rules.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// Longest accepted cache key, in bytes.
pub const MAX_KEY_LEN: usize = 1024;

/// A cache protocol; part of the storage hash so two protocols never share an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum CacheProtocol {
    /// Gradle `HttpBuildCache`.
    Gradle,
    /// sccache over `WebDAV`.
    Sccache,
    /// Turborepo remote cache v8.
    Turbo,
    /// Bazel HTTP action cache.
    BazelAc,
    /// Bazel HTTP content-addressable storage.
    BazelCas,
    /// `cachette exec` action results.
    Action,
}

impl CacheProtocol {
    /// Stable name mixed into the storage hash. Never change an existing value.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gradle => "gradle",
            Self::Sccache => "sccache",
            Self::Turbo => "turbo",
            Self::BazelAc => "bazel-ac",
            Self::BazelCas => "bazel-cas",
            Self::Action => "action",
        }
    }
}

impl fmt::Display for CacheProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A BLAKE3 digest.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ContentHash([u8; 32]);

const HEX: &[u8; 16] = b"0123456789abcdef";

impl ContentHash {
    /// Wraps raw digest bytes.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Hashes `data` with BLAKE3.
    pub fn of(data: &[u8]) -> Self {
        Self(*blake3::hash(data).as_bytes())
    }

    /// The raw digest bytes.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Lowercase hexadecimal form, 64 characters.
    pub fn to_hex(&self) -> String {
        let mut out = String::with_capacity(64);
        for byte in self.0 {
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        out
    }

    /// Parses 64 hexadecimal characters, either case.
    pub fn from_hex(hex: &str) -> Result<Self, CoreError> {
        let reject = |reason: &'static str| CoreError::InvalidHash { reason };
        let bytes = hex.as_bytes();
        if bytes.len() != 64 {
            return Err(reject("expected 64 hexadecimal characters"));
        }
        let mut out = [0u8; 32];
        let (pairs, _) = bytes.as_chunks::<2>();
        for (slot, [high, low]) in out.iter_mut().zip(pairs) {
            let (Some(high), Some(low)) = (hex_value(*high), hex_value(*low)) else {
                return Err(reject("not a hexadecimal character"));
            };
            *slot = (high << 4) | low;
        }
        Ok(Self(out))
    }

    /// The first two hex characters: the fan-out directory under which the entry is stored.
    pub fn shard(&self) -> String {
        let [first, ..] = self.0;
        let mut shard = String::with_capacity(2);
        shard.push(char::from(HEX[usize::from(first >> 4)]));
        shard.push(char::from(HEX[usize::from(first & 0x0f)]));
        shard
    }
}

const fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

impl fmt::Debug for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ContentHash({})", self.to_hex())
    }
}

impl fmt::Display for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

impl FromStr for ContentHash {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_hex(s)
    }
}

impl TryFrom<String> for ContentHash {
    type Error = CoreError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::from_hex(&value)
    }
}

impl From<ContentHash> for String {
    fn from(value: ContentHash) -> Self {
        value.to_hex()
    }
}

/// A validated, normalised cache key as sent by a client.
///
/// The key is kept verbatim, case included, so external digests (Bazel SHA-256, Gradle, Turborepo
/// and sccache hashes) survive unchanged. Normalisation strips one leading `/` (a routing
/// artefact); everything else that is unsafe is rejected rather than rewritten.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct CacheKey(String);

impl CacheKey {
    /// Normalises and validates `raw`.
    ///
    /// Rejected: empty keys, keys over [`MAX_KEY_LEN`] bytes, control characters (NUL included),
    /// backslashes, and empty, `.` or `..` path segments.
    pub fn new(raw: &str) -> Result<Self, CoreError> {
        let reject = |reason: &'static str| CoreError::InvalidKey { reason };
        let key = raw.strip_prefix('/').unwrap_or(raw);
        if key.is_empty() {
            return Err(reject("empty"));
        }
        if key.len() > MAX_KEY_LEN {
            return Err(reject("longer than 1024 bytes"));
        }
        if key.contains('\0') {
            return Err(reject("contains a NUL byte"));
        }
        if key.chars().any(char::is_control) {
            return Err(reject("contains a control character"));
        }
        if key.contains('\\') {
            return Err(reject("contains a backslash"));
        }
        for segment in key.split('/') {
            match segment {
                "" => return Err(reject("empty path segment")),
                "." | ".." => return Err(reject("'.' or '..' path segment")),
                _ => {}
            }
        }
        Ok(Self(key.to_owned()))
    }

    /// The normalised key.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The hash under which the entry is stored: `BLAKE3(protocol "\0" key)`.
    pub fn storage_hash(&self, protocol: CacheProtocol) -> ContentHash {
        let mut hasher = blake3::Hasher::new();
        hasher.update(protocol.as_str().as_bytes());
        hasher.update(&[0]);
        hasher.update(self.0.as_bytes());
        ContentHash(*hasher.finalize().as_bytes())
    }
}

impl TryFrom<String> for CacheKey {
    type Error = CoreError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(&value)
    }
}

impl From<CacheKey> for String {
    fn from(value: CacheKey) -> Self {
        value.0
    }
}

impl FromStr for CacheKey {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl fmt::Display for CacheKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Splits a validated relative path into components, dropping `.` and empty segments.
///
/// Returns an empty list for the worktree root (`.`).
fn path_components(path: &str) -> Result<Vec<&str>, CoreError> {
    let reject = |reason: &'static str| CoreError::InvalidPath {
        path: path.chars().take(MAX_KEY_LEN).collect(),
        reason,
    };
    if path.is_empty() {
        return Err(reject("empty"));
    }
    if path.contains('\0') {
        return Err(reject("contains a NUL byte"));
    }
    if path.contains('\\') {
        return Err(reject("contains a backslash"));
    }
    if path.starts_with('/') {
        return Err(reject("must be relative"));
    }
    let mut components = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => return Err(reject("contains '..'")),
            // Case-insensitive: on APFS and NTFS `.GIT` is the repository metadata too.
            _ if segment.to_lowercase() == ".git" => {
                return Err(reject("is or lies under .git"));
            }
            _ => components.push(segment),
        }
    }
    Ok(components)
}

/// Checks that `path` is a safe worktree-relative path.
///
/// Rejected: empty paths, NUL, backslashes, absolute paths, any `..` component, and any `.git`
/// component. `.` (the worktree root) is valid.
pub fn validate_rel_path(path: &str) -> Result<(), CoreError> {
    path_components(path).map(drop)
}

fn has_glob_meta(component: &str) -> bool {
    component.contains(['*', '?', '[', ']', '{', '}'])
}

fn lowercase_all(components: &[&str]) -> Vec<String> {
    components.iter().map(|c| c.to_lowercase()).collect()
}

/// Checks the `outputs` roots of a task against its `inputs` (paths or globs).
///
/// Each output must pass [`validate_rel_path`], must not be the worktree root, and must neither
/// contain, lie under nor equal another output or an input. For a glob input, only the literal
/// directory prefix before the first wildcard counts, so `**/*.rs` (empty prefix) conflicts with
/// every output: write `src/**/*.rs` instead. Comparison ignores Unicode case, as macOS volumes do.
pub fn validate_output_roots(outputs: &[String], inputs: &[String]) -> Result<(), CoreError> {
    let mut output_parts = Vec::with_capacity(outputs.len());
    for output in outputs {
        let components = path_components(output)?;
        if components.is_empty() {
            return Err(CoreError::InvalidPath {
                path: output.clone(),
                reason: "an output root cannot be the worktree root",
            });
        }
        output_parts.push((output, lowercase_all(&components)));
    }
    let mut input_prefixes = Vec::with_capacity(inputs.len());
    for input in inputs {
        let components = path_components(input)?;
        let literal: Vec<&str> = components
            .into_iter()
            .take_while(|c| !has_glob_meta(c))
            .collect();
        input_prefixes.push(lowercase_all(&literal));
    }
    for (index, (output, parts)) in output_parts.iter().enumerate() {
        for (other, other_parts) in &output_parts[index + 1..] {
            if parts.starts_with(other_parts) || other_parts.starts_with(parts) {
                return Err(CoreError::InvalidPath {
                    path: (*output).clone(),
                    reason: if output == other {
                        "listed twice in outputs"
                    } else {
                        "overlaps another output root"
                    },
                });
            }
        }
        for prefix in &input_prefixes {
            if parts.starts_with(prefix) || prefix.starts_with(parts) {
                return Err(CoreError::InvalidPath {
                    path: (*output).clone(),
                    reason: if prefix.is_empty() {
                        "overlaps an input glob with no literal directory prefix"
                    } else {
                        "overlaps an input; outputs must be disjoint from inputs"
                    },
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn hash_hex_roundtrip_and_shard() {
        let hash = ContentHash::of(b"cachette");
        let hex = hash.to_hex();
        assert_eq!(hex.len(), 64);
        assert_eq!(ContentHash::from_hex(&hex).unwrap(), hash);
        assert_eq!(
            ContentHash::from_hex(&hex.to_ascii_uppercase()).unwrap(),
            hash
        );
        assert_eq!(hash.shard(), hex[..2]);
        assert_eq!(hash.to_string(), hex);
        assert_eq!(serde_json::to_string(&hash).unwrap(), format!("\"{hex}\""));
        assert!(format!("{hash:?}").contains(&hex));
    }

    #[test]
    fn hash_rejects_bad_hex() {
        for bad in ["", "ab", &"g".repeat(64), &"a".repeat(63), &"a".repeat(65)] {
            assert!(ContentHash::from_hex(bad).is_err(), "{bad:?}");
        }
        assert!(ContentHash::from_hex(&format!("é{}", "a".repeat(62))).is_err());
    }

    #[test]
    fn known_blake3_vector() {
        assert_eq!(
            ContentHash::of(b"").to_hex(),
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
    }

    #[test]
    fn keys_preserve_external_digests() {
        let digest = "A1b2".repeat(16);
        assert_eq!(CacheKey::new(&digest).unwrap().as_str(), digest);
        assert_eq!(
            CacheKey::new("ab/cd/abcdef0123").unwrap().as_str(),
            "ab/cd/abcdef0123"
        );
        assert_eq!(CacheKey::new("/abc").unwrap().as_str(), "abc");
    }

    #[test]
    fn keys_reject_unsafe_input() {
        let too_long = "a".repeat(MAX_KEY_LEN + 1);
        for bad in [
            "", "/", "..", "a/../b", "a/./b", "a//b", "a/", "//a", "a\0b", "a\nb", "a\\b",
            &too_long,
        ] {
            assert!(CacheKey::new(bad).is_err(), "{bad:?}");
        }
        assert!(CacheKey::new(&"a".repeat(MAX_KEY_LEN)).is_ok());
        assert!(
            CacheKey::new("a..b").is_ok(),
            "'..' inside a segment is harmless"
        );
    }

    #[test]
    fn storage_hash_is_domain_separated_by_protocol() {
        let key = CacheKey::new("abc").unwrap();
        let mut expected = blake3::Hasher::new();
        expected.update(b"gradle\0abc");
        assert_eq!(
            key.storage_hash(CacheProtocol::Gradle).as_bytes(),
            expected.finalize().as_bytes()
        );
        assert_ne!(
            key.storage_hash(CacheProtocol::Gradle),
            key.storage_hash(CacheProtocol::Sccache)
        );
        assert_eq!(CacheProtocol::BazelAc.as_str(), "bazel-ac");
        assert_eq!(
            serde_json::to_string(&CacheProtocol::BazelCas).unwrap(),
            "\"bazel-cas\""
        );
    }

    #[test]
    fn rel_paths() {
        for ok in [
            ".",
            "src",
            "src/main.rs",
            "./src",
            "dist/",
            "a//b",
            "src/**/*.rs",
            ".github/x",
        ] {
            assert!(validate_rel_path(ok).is_ok(), "{ok:?}");
        }
        for bad in [
            "",
            "/etc",
            "..",
            "a/../b",
            "../a",
            ".git",
            ".git/hooks",
            "a/.git/x",
            ".GIT/config",
            "a\\b",
            "a\0b",
        ] {
            assert!(validate_rel_path(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn outputs_must_be_disjoint_from_inputs() {
        let inputs = strings(&["src", "Cargo.toml", "crates/*/src/**/*.rs"]);
        assert!(validate_output_roots(&strings(&["target", "dist/bundle"]), &inputs).is_ok());
        for bad in [
            "src",
            "src/gen",
            "Cargo.toml",
            "crates",
            "crates/core/src",
            "SRC",
        ] {
            assert!(
                validate_output_roots(&strings(&[bad]), &inputs).is_err(),
                "{bad:?} overlaps an input"
            );
        }
    }

    #[test]
    fn unicode_case_conflicts_between_worktree_paths() {
        assert!(validate_output_roots(&strings(&["État/out"]), &strings(&["état/**"])).is_err());
        assert!(validate_output_roots(&strings(&["État", "état/out"]), &[]).is_err());
        assert!(validate_rel_path("src/.GiT/config").is_err());
    }

    #[test]
    fn root_prefixed_globs_conflict_with_every_output() {
        assert!(validate_output_roots(&strings(&["target"]), &strings(&["**/*.rs"])).is_err());
        assert!(validate_output_roots(&strings(&["target"]), &strings(&["."])).is_err());
    }

    #[test]
    fn outputs_must_be_disjoint_from_each_other_and_safe() {
        assert!(validate_output_roots(&strings(&["dist", "dist/a"]), &[]).is_err());
        assert!(validate_output_roots(&strings(&["dist", "dist/"]), &[]).is_err());
        assert!(validate_output_roots(&strings(&["."]), &[]).is_err());
        assert!(validate_output_roots(&strings(&[".git/hooks"]), &[]).is_err());
        assert!(validate_output_roots(&strings(&["../x"]), &[]).is_err());
        assert!(validate_output_roots(&strings(&["/abs"]), &[]).is_err());
        assert!(validate_output_roots(&strings(&["a", "b"]), &[]).is_ok());
    }

    proptest! {
        #[test]
        fn keys_with_dot_dot_segments_are_rejected(
            before in "[a-z0-9]{0,8}",
            after in "[a-z0-9]{0,8}",
        ) {
            let key = format!("{before}/../{after}");
            prop_assert!(CacheKey::new(&key).is_err());
        }

        #[test]
        fn accepted_keys_are_safe(raw in "\\PC{0,40}") {
            if let Ok(key) = CacheKey::new(&raw) {
                prop_assert!(!key.as_str().is_empty() && key.as_str().len() <= MAX_KEY_LEN);
                prop_assert!(key.as_str().split('/').all(|s| !s.is_empty() && s != "." && s != ".."));
                prop_assert!(!key.as_str().chars().any(char::is_control));
            }
        }

        #[test]
        fn hex_roundtrips(bytes in any::<[u8; 32]>()) {
            let hash = ContentHash::from_bytes(bytes);
            prop_assert_eq!(ContentHash::from_hex(&hash.to_hex()).unwrap(), hash);
            prop_assert_eq!(hash.shard(), hash.to_hex()[..2].to_owned());
        }

        #[test]
        fn storage_hash_differs_across_protocols(key in "[a-z0-9]{1,32}") {
            let key = CacheKey::new(&key).unwrap();
            prop_assert_ne!(
                key.storage_hash(CacheProtocol::BazelAc),
                key.storage_hash(CacheProtocol::BazelCas)
            );
        }

        #[test]
        fn output_equal_to_or_under_an_input_directory_is_rejected(
            dir in "[a-z]{1,6}(/[a-z]{1,6}){0,2}",
            below in proptest::option::of("[a-z]{1,6}"),
        ) {
            let output = match below {
                Some(child) => format!("{dir}/{child}"),
                None => dir.clone(),
            };
            prop_assert!(validate_output_roots(&[output], &[dir]).is_err());
        }

        #[test]
        fn paths_with_git_or_parent_components_are_rejected(
            before in "([a-z]{1,5}/){0,2}",
            after in "(/[a-z]{1,5}){0,2}",
            bad in prop::sample::select(vec![".git", "..", ".GIT"]),
        ) {
            let path = format!("{before}{bad}{after}");
            prop_assert!(validate_rel_path(&path).is_err());
        }
    }
}
