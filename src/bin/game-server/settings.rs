//! The server's settings, read from the environment once at the start. Every variable, its
//! default and what it takes is listed in `docs/configuration.md`; one that cannot be used
//! stops the server with a message that names it.

use game_server::{
    BrowserRoutePrefix, DEFAULT_HOST_STATUS_PORT, MatchHostStatusConfig,
    MatchHostWebTransportConfig, MatchId, WebTransportConfig,
};
use std::ffi::OsString;
use std::fmt::Display;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

const DEFAULT_PORT: u16 = 4433;
const DEFAULT_DRAIN_GRACE_MS: u64 = 500;
const DEFAULT_SESSION_PATH: &str = "/game";

/// What one server process serves.
#[derive(Debug)]
pub enum Settings {
    /// One match at one path.
    Single(WebTransportConfig),
    /// Every named match behind one listener, with the status surface beside it.
    Hosted {
        match_ids: Vec<MatchId>,
        transport: MatchHostWebTransportConfig,
        status: MatchHostStatusConfig,
        recovery_directory: Option<PathBuf>,
    },
}

/// The settings `variable` answers for, the defaults for those it has none for.
pub fn read(variable: impl Fn(&str) -> Option<OsString>) -> Result<Settings, String> {
    let path = |name| variable(name).map(PathBuf::from);
    let port = parsed(&variable, "GAME_SERVER_PORT")?.unwrap_or(DEFAULT_PORT);
    let status_port =
        parsed(&variable, "GAME_SERVER_STATUS_PORT")?.unwrap_or(DEFAULT_HOST_STATUS_PORT);
    let certificate_pem = path("GAME_SERVER_CERT_PEM").unwrap_or_else(|| "cert.pem".into());
    let private_key_pem = path("GAME_SERVER_KEY_PEM").unwrap_or_else(|| "key.pem".into());
    let session_path = text(&variable, "GAME_SERVER_SESSION_PATH")?
        .unwrap_or_else(|| DEFAULT_SESSION_PATH.to_owned());
    let drain_grace = Duration::from_millis(
        parsed(&variable, "GAME_SERVER_DRAIN_GRACE_MS")?.unwrap_or(DEFAULT_DRAIN_GRACE_MS),
    );
    let match_id = text(&variable, "GAME_SERVER_MATCH_ID")?
        .map(|id| MatchId::new(id).map_err(|error| format!("GAME_SERVER_MATCH_ID: {error}")))
        .transpose()?;
    let match_ids = text(&variable, "GAME_SERVER_MATCH_IDS")?
        .map(|list| match_ids(&list))
        .transpose()?;
    let recovery_path = path("GAME_SERVER_RECOVERY_PATH");
    let recovery_directory = path("GAME_SERVER_RECOVERY_DIR");
    let route_prefix = |base: String| {
        BrowserRoutePrefix::new(base).map_err(|error| format!("GAME_SERVER_SESSION_PATH: {error}"))
    };

    let Some(match_ids) = match_ids else {
        if recovery_directory.is_some() {
            return Err(
                "GAME_SERVER_RECOVERY_DIR requires GAME_SERVER_MATCH_IDS; use \
                 GAME_SERVER_RECOVERY_PATH for single-match serving"
                    .into(),
            );
        }
        return Ok(Settings::Single(WebTransportConfig {
            port,
            certificate_pem,
            private_key_pem,
            session_path: match match_id {
                Some(id) => route_prefix(session_path)?.match_path(&id),
                None => session_path,
            },
            recovery_path,
            drain_grace,
        }));
    };
    if match_id.is_some() {
        return Err("GAME_SERVER_MATCH_IDS and GAME_SERVER_MATCH_ID are mutually exclusive".into());
    }
    if recovery_path.is_some() {
        return Err(
            "GAME_SERVER_RECOVERY_PATH is single-match only; use GAME_SERVER_RECOVERY_DIR with \
             GAME_SERVER_MATCH_IDS"
                .into(),
        );
    }
    Ok(Settings::Hosted {
        match_ids,
        transport: MatchHostWebTransportConfig {
            port,
            bind_ip: None,
            certificate_pem,
            private_key_pem,
            route_prefix: route_prefix(session_path)?,
            allowed_origins: None,
            drain_grace,
        },
        status: MatchHostStatusConfig { port: status_port },
        recovery_directory,
    })
}

fn text(variable: impl Fn(&str) -> Option<OsString>, name: &str) -> Result<Option<String>, String> {
    variable(name)
        .map(|value| {
            value
                .into_string()
                .map_err(|value| format!("{name}: {value:?} is not valid UTF-8"))
        })
        .transpose()
}

fn parsed<T: FromStr<Err: Display>>(
    variable: impl Fn(&str) -> Option<OsString>,
    name: &str,
) -> Result<Option<T>, String> {
    text(variable, name)?
        .map(|value| {
            value
                .parse()
                .map_err(|error| format!("{name}: {value:?} cannot be used: {error}"))
        })
        .transpose()
}

fn match_ids(list: &str) -> Result<Vec<MatchId>, String> {
    list.split(',')
        .map(|id| MatchId::new(id).map_err(|error| format!("GAME_SERVER_MATCH_IDS: {error}")))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(set: &[(&str, &str)]) -> Result<Settings, String> {
        read(|name| {
            set.iter()
                .find(|(variable, _)| *variable == name)
                .map(|(_, value)| value.into())
        })
    }

    #[test]
    fn nothing_set_serves_one_match_at_the_default_path() {
        let Settings::Single(config) = with(&[]).unwrap() else {
            panic!("expected single-match serving");
        };
        assert_eq!(config.port, 4433);
        assert_eq!(config.session_path, "/game");
        assert_eq!(config.certificate_pem.as_os_str(), "cert.pem");
        assert_eq!(config.private_key_pem.as_os_str(), "key.pem");
        assert_eq!(config.recovery_path, None);
        assert_eq!(config.drain_grace, Duration::from_millis(500));
    }

    #[test]
    fn every_single_match_setting_is_heard() {
        let Settings::Single(config) = with(&[
            ("GAME_SERVER_PORT", "5000"),
            ("GAME_SERVER_CERT_PEM", "a.pem"),
            ("GAME_SERVER_KEY_PEM", "b.pem"),
            ("GAME_SERVER_SESSION_PATH", "/play"),
            ("GAME_SERVER_MATCH_ID", "alpha"),
            ("GAME_SERVER_RECOVERY_PATH", "match.recovery"),
            ("GAME_SERVER_DRAIN_GRACE_MS", "50"),
        ])
        .unwrap() else {
            panic!("expected single-match serving");
        };
        assert_eq!(config.port, 5000);
        assert_eq!(config.session_path, "/play/matches/alpha");
        assert_eq!(config.certificate_pem.as_os_str(), "a.pem");
        assert_eq!(config.private_key_pem.as_os_str(), "b.pem");
        assert_eq!(config.recovery_path, Some("match.recovery".into()));
        assert_eq!(config.drain_grace, Duration::from_millis(50));
    }

    #[test]
    fn every_hosted_setting_is_heard() {
        let Settings::Hosted {
            match_ids,
            transport,
            status,
            recovery_directory,
        } = with(&[
            ("GAME_SERVER_PORT", "5000"),
            ("GAME_SERVER_STATUS_PORT", "5001"),
            ("GAME_SERVER_SESSION_PATH", "/play"),
            ("GAME_SERVER_MATCH_IDS", "alpha,beta"),
            ("GAME_SERVER_RECOVERY_DIR", "host.recovery"),
        ])
        .unwrap()
        else {
            panic!("expected hosted serving");
        };
        assert_eq!(
            match_ids.iter().map(MatchId::as_str).collect::<Vec<_>>(),
            ["alpha", "beta"]
        );
        assert_eq!((transport.port, status.port), (5000, 5001));
        assert_eq!(transport.route_prefix.as_str(), "/play");
        assert_eq!(recovery_directory, Some("host.recovery".into()));
    }

    #[test]
    fn a_bad_value_is_refused_by_the_name_of_its_variable() {
        for (name, value) in [
            ("GAME_SERVER_PORT", "gate"),
            ("GAME_SERVER_PORT", "65536"),
            ("GAME_SERVER_STATUS_PORT", ""),
            ("GAME_SERVER_DRAIN_GRACE_MS", "-1"),
            ("GAME_SERVER_MATCH_ID", "a b"),
            ("GAME_SERVER_MATCH_IDS", ""),
            ("GAME_SERVER_MATCH_IDS", "alpha,"),
            // Only single-match serving writes one file; hosted serving writes a directory.
            ("GAME_SERVER_RECOVERY_DIR", "host.recovery"),
        ] {
            let error = with(&[(name, value)]).expect_err(value);
            assert!(error.contains(name), "{name}={value}: {error}");
        }
        for (name, value) in [
            ("GAME_SERVER_SESSION_PATH", "game"),
            ("GAME_SERVER_MATCH_ID", "beta"),
            ("GAME_SERVER_RECOVERY_PATH", "match.recovery"),
        ] {
            let error = with(&[("GAME_SERVER_MATCH_IDS", "alpha"), (name, value)])
                .expect_err("hosted serving refuses this setting");
            assert!(error.contains(name), "{name}={value}: {error}");
        }
    }
}
